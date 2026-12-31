package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"gopkg.in/yaml.v3"
)

// fullRefreshMacro is continuo's full refresh macro, which the full refresh
// step adds to a copy of the project for one task.
const fullRefreshMacro = `{#- continuo's full refresh macro. continuo-dbt adds this file to a copy of
    the project for one task: an operator's full refresh of a seed whose
    +full_refresh: false keeps its table on every other load. It answers yes
    for the seed whose relation CONTINUO_FULL_REFRESH_RELATION names
    (<schema>.<table>, lower case), so dbt creates the seed's table again (on
    Postgres and DuckDB it drops it, on Trino the seed load macro replaces it),
    and asks dbt's own macro for every other node. -#}
{% macro should_full_refresh() %}
  {%- set relation = env_var('CONTINUO_FULL_REFRESH_RELATION', '') | lower -%}
  {%- if relation and model is defined and model.resource_type == 'seed'
        and (model.schema ~ '.' ~ model.alias) | lower == relation -%}
    {{ return(true) }}
  {%- endif -%}
  {{ return(dbt.should_full_refresh()) }}
{% endmacro %}
`

const macroFileStem = "continuo_full_refresh"

var (
	macroDefinition           = regexp.MustCompile(`\{%-?\s*macro\s+(\w+)\s*\(`)
	materializationDefinition = regexp.MustCompile(`\{%-?\s*materialization\s+(\w+)\s*((?:,[^%]*)?)-?%\}`)
	adapterArgument           = regexp.MustCompile(`\badapter\s*=\s*['"](\w+)['"]`)
	jinjaComment              = regexp.MustCompile(`(?s)\{#.*?#\}`)
)

// definition is what a macro file defines: a macro (adapter "") or a
// materialization for an adapter ("default" for every adapter).
type definition struct {
	kind          definitionKind
	name, adapter string
}

// definitionKind is the Jinja block a definition is: a macro or a
// materialization.
type definitionKind string

const (
	macroKind           definitionKind = "macro"
	materializationKind definitionKind = "materialization"
)

// shouldFullRefresh is dbt's own should_full_refresh macro, which the full
// refresh macro takes the place of.
var shouldFullRefresh = definition{macroKind, "should_full_refresh", ""}

// definitions are the definitions text holds outside a Jinja comment: each
// macro, and each materialization with the adapter it names ("default" when
// it names none). dbt reads a materialization's arguments in any order.
func definitions(text []byte) map[definition]bool {
	text = jinjaComment.ReplaceAll(text, nil)
	found := map[definition]bool{}
	for _, m := range macroDefinition.FindAllSubmatch(text, -1) {
		found[definition{macroKind, string(m[1]), ""}] = true
	}
	for _, m := range materializationDefinition.FindAllSubmatch(text, -1) {
		adapter := "default"
		if a := adapterArgument.FindSubmatch(m[2]); a != nil {
			adapter = string(a[1])
		}
		found[definition{materializationKind, string(m[1]), adapter}] = true
	}
	return found
}

func (d definition) String() string {
	if d.kind == macroKind {
		return "a macro named " + d.name
	}
	return "a " + d.name + " materialization for the " + d.adapter + " adapter"
}

// macroSet is what addMacros adds: the full refresh macro, the seed load
// macro, and the empty seed load of loadCsvRowsEngine, the
// <engine>__load_csv_rows macro of an engine whose seed materialization is
// dbt's own ("" for none).
type macroSet struct {
	fullRefresh       bool
	seedLoad          bool
	loadCsvRowsEngine string
}

// addMacros adds the macros of set to project, once each macro path is one
// dbt reads as written inside projectCopy (checkedMacroPaths) and no project
// file defines what a macro defines: it writes each macro into the project's
// first macro path under a file name the project does not use, and removes
// the run results a previous dbt command left, so the checks read only those
// of the command the program runs.
func addMacros(project, projectCopy string, set macroSet) error {
	paths, err := checkedMacroPaths(project, projectCopy)
	if err != nil {
		return err
	}
	if err := checkNoConflicts(project, paths, set); err != nil {
		return err
	}
	dir := filepath.Join(project, paths[0])
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: a macro path dbt reads, made as a shell's mkdir makes it
		return err
	}
	if set.fullRefresh {
		if err := writeMacro(dir, macroFileStem, fullRefreshMacro); err != nil {
			return err
		}
	}
	if set.seedLoad {
		if err := writeMacro(dir, seedLoadMacroFileStem, trinoSeedLoadMacro); err != nil {
			return err
		}
	}
	if set.loadCsvRowsEngine != "" {
		if err := writeMacro(dir, emptySeedMacroFileStem, emptySeedMacro(set.loadCsvRowsEngine)); err != nil {
			return err
		}
	}
	return removeIfPresent(runResultsPath(project))
}

// checkNoConflicts refuses a project file that defines what a macro continuo
// adds defines: should_full_refresh for the full refresh macro, a seed
// materialization for the trino adapter (which dbt would find twice in the
// root project) or a macro of the same name for the seed load macro, and the
// engine's load_csv_rows for the empty seed load.
func checkNoConflicts(project string, paths []string, set macroSet) error {
	if set.fullRefresh {
		found, err := filesDefining(project, paths, map[definition]bool{shouldFullRefresh: true})
		if err != nil {
			return err
		}
		if files := found[shouldFullRefresh]; len(files) > 0 {
			return refusal{macroConflict, "the project already defines a macro named should_full_refresh (" + strings.Join(files, ", ") +
				"), so continuo cannot add its full refresh macro; remove that macro, or set +full_refresh: true on the seed"}
		}
	}
	if set.seedLoad {
		if d, files, err := firstDefined(project, paths, trinoSeedLoadMacro); err != nil {
			return err
		} else if files != nil {
			return refusal{seedLoadMacroConflict, "the project already defines " + d.String() + " (" + strings.Join(files, ", ") +
				"), so continuo cannot add its seed load macro, which loads the seed without dropping its table; remove it" +
				" from the project: continuo loads every seed on Trino with its own"}
		}
	}
	if set.loadCsvRowsEngine != "" {
		if d, files, err := firstDefined(project, paths, emptySeedMacro(set.loadCsvRowsEngine)); err != nil {
			return err
		} else if files != nil {
			return refusal{seedLoadMacroConflict, "the project already defines " + d.String() + " (" + strings.Join(files, ", ") +
				"), so continuo cannot add its empty seed load, which creates the seed's table in a release check with no" +
				" rows; remove it from the project: a release check never loads a seed's rows"}
		}
	}
	return nil
}

// firstDefined is the first, in a stable order, of what macro defines that a
// file of the project's macro paths defines too, with those files; nil files
// when the project defines none of it.
func firstDefined(project string, paths []string, macro string) (definition, []string, error) {
	found, err := filesDefining(project, paths, definitions([]byte(macro)))
	if err != nil || len(found) == 0 {
		return definition{}, nil, err
	}
	defined := make([]definition, 0, len(found))
	for d := range found {
		defined = append(defined, d)
	}
	sort.Slice(defined, func(i, j int) bool {
		a, b := defined[i], defined[j]
		if a.kind != b.kind {
			return a.kind < b.kind
		}
		if a.name != b.name {
			return a.name < b.name
		}
		return a.adapter < b.adapter
	})
	return defined[0], found[defined[0]], nil
}

// writeMacro writes macro into dir under the first file name of stem the
// directory does not hold.
func writeMacro(dir, stem, macro string) error {
	f, err := os.OpenFile(unusedMacroFile(dir, stem), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644) //nolint:gosec // G302,G304: a macro file of the copy, which dbt reads
	if err != nil {
		return err
	}
	if _, err := f.WriteString(macro); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// macroPaths are the macro paths project's dbt_project.yml declares, and
// ["macros"] when it declares none.
func macroPaths(project string) ([]string, error) {
	return pathSetting(project, "macro-paths", "macros")
}

// pathSetting is the setting name of project's dbt_project.yml, a single path
// or a list of them, and [missing] when it declares none. Only the setting's
// value is read, as dbt's YAML reader (PyYAML's safe load) gives it: see
// mappingValue.
func pathSetting(project, name, missing string) ([]string, error) {
	top, err := projectSettings(project)
	if err != nil {
		return nil, err
	}
	var declared []*yaml.Node
	if v := withoutAlias(mappingValue(top, name, 0)); v != nil {
		switch v.Kind {
		case yaml.ScalarNode:
			declared = []*yaml.Node{v}
		case yaml.SequenceNode:
			declared = v.Content
		}
	}
	var paths []string
	for _, p := range declared {
		if p = withoutAlias(p); p != nil && isString(p) && strings.TrimSpace(p.Value) != "" {
			paths = append(paths, p.Value)
		}
	}
	if len(paths) == 0 {
		return []string{missing}, nil
	}
	return paths, nil
}

// projectFile is the file that makes a folder a dbt project.
const projectFile = "dbt_project.yml"

// projectSettings is the mapping project's dbt_project.yml holds.
func projectSettings(project string) (*yaml.Node, error) {
	return yamlMapping(filepath.Join(project, projectFile))
}

// yamlMapping is the top node of the YAML file at path, nil for an empty file.
func yamlMapping(path string) (*yaml.Node, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: a YAML file of the project
	if err != nil {
		return nil, fmt.Errorf("%s cannot be read (%w)", path, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s cannot be read (it is not valid YAML: %s)", path, strings.ReplaceAll(err.Error(), "\n", " "))
	}
	if doc.Kind == yaml.DocumentNode && len(doc.Content) > 0 {
		return doc.Content[0], nil
	}
	return nil, nil
}

// maxMergeDepth bounds how deep mappingValue follows merge keys into merged
// mappings, and how many aliases in a row withoutAlias follows.
const maxMergeDepth = 64

// mappingValue is the value the mapping m holds for the string key name, as
// PyYAML's safe load reads it: the last such key m holds, else the value its
// merge keys (<<) give, where a later merge key wins over an earlier one and,
// in one merge key's list, an earlier mapping wins over a later one. Nil when
// m is no mapping or holds no such key.
func mappingValue(m *yaml.Node, name string, depth int) *yaml.Node {
	m = withoutAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || depth > maxMergeDepth {
		return nil
	}
	var explicit *yaml.Node
	var merges []*yaml.Node
	for i := 0; i+1 < len(m.Content); i += 2 {
		key, value := withoutAlias(m.Content[i]), m.Content[i+1]
		switch {
		case key == nil:
		case key.Kind == yaml.ScalarNode && key.ShortTag() == "!!merge":
			merges = append(merges, value)
		case isString(key) && key.Value == name:
			explicit = value
		}
	}
	if explicit != nil {
		return explicit
	}
	for i := len(merges) - 1; i >= 0; i-- {
		merged := withoutAlias(merges[i])
		sources := []*yaml.Node{merged}
		if merged != nil && merged.Kind == yaml.SequenceNode {
			sources = merged.Content
		}
		for _, source := range sources {
			if v := mappingValue(source, name, depth+1); v != nil {
				return v
			}
		}
	}
	return nil
}

// withoutAlias is the node n stands for: the node an alias names, else n.
func withoutAlias(n *yaml.Node) *yaml.Node {
	for i := 0; n != nil && n.Kind == yaml.AliasNode && i <= maxMergeDepth; i++ {
		n = n.Alias
	}
	return n
}

// isString reports whether n is a scalar dbt's YAML reader (PyYAML's safe
// load, YAML 1.1) reads as a string: one with the tag !!str, a quoted or block
// scalar, or a plain one that none of YAML 1.1's implicit types (yaml11Typed)
// takes.
func isString(n *yaml.Node) bool {
	switch {
	case n.Kind != yaml.ScalarNode:
		return false
	case n.Style&yaml.TaggedStyle != 0:
		return n.ShortTag() == "!!str"
	case n.Style&(yaml.DoubleQuotedStyle|yaml.SingleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) != 0:
		return true
	default:
		return !yaml11Typed.MatchString(n.Value)
	}
}

// yaml11Typed matches a plain scalar that PyYAML's implicit resolvers read as
// another type than a string: a boolean, a float, an integer (sexagesimal
// included), a merge key, a null, a timestamp or a value key.
var yaml11Typed = regexp.MustCompile(`^(?:` + strings.Join([]string{
	`yes|Yes|YES|no|No|NO|true|True|TRUE|false|False|FALSE|on|On|ON|off|Off|OFF`,
	`[-+]?(?:[0-9][0-9_]*)\.[0-9_]*(?:[eE][-+][0-9]+)?|\.[0-9][0-9_]*(?:[eE][-+][0-9]+)?` +
		`|[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+\.[0-9_]*|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN)`,
	`[-+]?0b[0-1_]+|[-+]?0[0-7_]+|[-+]?(?:0|[1-9][0-9_]*)|[-+]?0x[0-9a-fA-F_]+|[-+]?[1-9][0-9_]*(?::[0-5]?[0-9])+`,
	`<<`,
	`~|null|Null|NULL|`,
	`[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]` +
		`|[0-9][0-9][0-9][0-9]-[0-9][0-9]?-[0-9][0-9]?(?:[Tt]|[ \t]+)[0-9][0-9]?:[0-9][0-9]:[0-9][0-9]` +
		`(?:\.[0-9]*)?(?:[ \t]*(?:Z|[-+][0-9][0-9]?(?::[0-9][0-9])?))?`,
	`=`,
}, "|") + `)$`)

// filesDefining are the .sql files under paths of project that define one of
// wanted outside a Jinja comment, relative to project and sorted, by the
// definition they define. A macro path that is a symlink is followed, as dbt
// follows it; a symlink to a folder below it is a folder, whatever its name,
// and is not walked into, and a folder that cannot be read is skipped.
func filesDefining(project string, paths []string, wanted map[definition]bool) (map[definition][]string, error) {
	found := map[definition][]string{}
	for _, root := range paths {
		dir := filepath.Join(project, root)
		err := fs.WalkDir(os.DirFS(dir), ".", func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return fs.SkipDir
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".sql") {
				return nil
			}
			file := filepath.Join(dir, filepath.FromSlash(p))
			if d.Type()&fs.ModeSymlink != 0 {
				if info, err := os.Stat(file); err == nil && info.IsDir() { //nolint:gosec // G703: a macro file of the project dbt loads, inside the copy (checkedMacroPaths)
					return nil
				}
			}
			body, err := os.ReadFile(file) //nolint:gosec // G304: a macro file of the project
			if err != nil {
				return err
			}
			for d := range definitions(body) {
				if !wanted[d] {
					continue
				}
				rel, err := filepath.Rel(project, file)
				if err != nil {
					return err
				}
				found[d] = append(found[d], filepath.ToSlash(rel))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for d := range found {
		sort.Strings(found[d])
	}
	return found, nil
}

// unusedMacroFile is the first of <stem>.sql, <stem>_1.sql, ... that dir does
// not hold, so no project file is overwritten.
func unusedMacroFile(dir, stem string) string {
	candidate := filepath.Join(dir, stem+".sql")
	for n := 1; exists(candidate); n++ {
		candidate = filepath.Join(dir, stem+"_"+strconv.Itoa(n)+".sql")
	}
	return candidate
}

func exists(p string) bool {
	_, err := os.Lstat(p) //nolint:gosec // G703: a macro file name in the project dbt loads, inside the copy (checkedMacroPaths)
	return err == nil
}

// runResultsPath is where dbt writes run_results.json for project: in
// DBT_TARGET_PATH, resolved against the project, else in the project's target
// directory.
func runResultsPath(project string) string {
	target := os.Getenv("DBT_TARGET_PATH")
	if target == "" {
		target = "target"
	}
	if !filepath.IsAbs(target) {
		target = filepath.Join(project, target)
	}
	return filepath.Join(target, "run_results.json")
}

// checkedRunResults are dbt's run results for project and the relations of
// the manifest beside them, refused for reason when dbt wrote none or they
// cannot be read, since continuo then cannot tell whatHappened; lookAt names
// what the operator should check, or is empty.
func checkedRunResults(project string, reason pkgmodel.FailureReason, whatHappened, lookAt string) ([]runResult, map[string]string, error) {
	results, relations, err := loadRunResults(project)
	if errors.Is(err, errNoRunResults) {
		message := "dbt wrote no run_results.json in " + filepath.Dir(runResultsPath(project)) + ", so continuo cannot tell " +
			whatHappened + "; check "
		if lookAt != "" {
			message += lookAt + ", and "
		}
		message += "that the seed command runs dbt with the DBT_TARGET_PATH it is given"
		return nil, nil, refusal{reason, message}
	}
	if err != nil {
		message := "dbt's run results cannot be read (" + err.Error() + "), so continuo cannot tell " + whatHappened
		if lookAt != "" {
			message += "; check " + lookAt
		}
		return nil, nil, refusal{reason, message}
	}
	return results, relations, nil
}

// errNoRunResults is loadRunResults finding no run_results.json.
var errNoRunResults = errors.New("dbt wrote no run_results.json")

// loadRunResults are dbt's run results for project and the relations of the
// manifest beside them; errNoRunResults when dbt wrote none, and the read's
// error when they cannot be read.
func loadRunResults(project string) ([]runResult, map[string]string, error) {
	path := runResultsPath(project)
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		return nil, nil, errNoRunResults
	}
	results, err := readRunResults(path)
	if err != nil {
		return nil, nil, err
	}
	return results, relationsByNode(filepath.Join(filepath.Dir(path), "manifest.json")), nil
}

// checkTableCreated refuses, as seed_full_refresh_kept_table, unless dbt's run
// results report CREATE for the seed relation names: dbt created its table
// again (on Postgres and DuckDB by dropping it, on Trino by replacing it) rather than
// inserting into it.
func checkTableCreated(project, relation string) error {
	results, relations, err := checkedRunResults(project, keptTable, "whether it created the table of "+relation+" again",
		"the table and the views below it")
	if err != nil {
		return err
	}
	for _, r := range seedResults(results) {
		if r.relation(relations) != relation {
			continue
		}
		code := r.code()
		if code != "CREATE" {
			if code == "" {
				code = "no code"
			}
			return refusal{keptTable, "dbt kept the table of " + relation + " and only inserted its rows (" + code +
				"): the full refresh macro did not reach dbt, so the table was not created again"}
		}
		return nil
	}
	return refusal{keptTable, "dbt's run results hold no result for the seed " + relation}
}

// runResult is the part of one result of dbt's run_results.json the checks read.
type runResult struct {
	UniqueID        string          `json:"unique_id"`
	Status          string          `json:"status"`
	RelationName    string          `json:"relation_name"`
	Message         string          `json:"message"`
	CompiledCode    string          `json:"compiled_code"`
	AdapterResponse json.RawMessage `json:"adapter_response"`
}

// seedResults are the results of seeds among results.
func seedResults(results []runResult) []runResult {
	var seeds []runResult
	for _, r := range results {
		if strings.HasPrefix(r.UniqueID, "seed.") {
			seeds = append(seeds, r)
		}
	}
	return seeds
}

// adapterMessage is the message of r's adapter response, "" when it states
// none.
func (r runResult) adapterMessage() string {
	var response struct {
		Message string `json:"_message"`
	}
	_ = json.Unmarshal(r.AdapterResponse, &response)
	return response.Message
}

func readRunResults(path string) ([]runResult, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the run results dbt wrote
	if err != nil {
		return nil, err
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	resultsRaw, ok := doc["results"]
	if !ok || isFalsy(resultsRaw) {
		return nil, nil
	}
	var entries []json.RawMessage
	if err := json.Unmarshal(resultsRaw, &entries); err != nil {
		return nil, errors.New("its results are not a list")
	}
	results := make([]runResult, 0, len(entries))
	for _, e := range entries {
		var r runResult
		if json.Unmarshal(e, &r) == nil {
			results = append(results, r)
		}
	}
	return results, nil
}

// isFalsy reports whether raw is a JSON value a run results file may hold for
// "no results": null, false, 0, an empty string, list or object.
func isFalsy(raw json.RawMessage) bool {
	switch strings.TrimSpace(string(raw)) {
	case "null", "false", "0", `""`, "[]", "{}":
		return true
	}
	return false
}

// relation is the <schema>.<table> r loaded, lower case: from its
// relation_name when dbt states one, else from relations, the manifest dbt
// wrote beside the run results (dbt states no relation_name for a seed on
// some adapters).
func (r runResult) relation(relations map[string]string) string {
	parts := strings.Split(r.RelationName, ".")
	if len(parts) >= 2 {
		for i, p := range parts {
			parts[i] = strings.Trim(p, "\"`[]")
		}
		return strings.ToLower(strings.Join(parts[len(parts)-2:], "."))
	}
	return relations[r.UniqueID]
}

// code is the first word of the adapter's response code, else of the result's
// message, upper case.
func (r runResult) code() string {
	var response struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(r.AdapterResponse, &response)
	text := response.Code
	if text == "" {
		text = r.Message
	}
	return strings.ToUpper(strings.Split(text, " ")[0])
}

// relationsByNode is the <schema>.<alias> of every node manifestPath holds,
// lower case, by unique_id; empty when the manifest cannot be read. A node of
// another shape than dbt writes is skipped.
func relationsByNode(manifestPath string) map[string]string {
	raw, err := os.ReadFile(manifestPath) //nolint:gosec // G304: the manifest dbt wrote
	if err != nil {
		return nil
	}
	var doc struct {
		Nodes map[string]json.RawMessage `json:"nodes"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	out := make(map[string]string, len(doc.Nodes))
	for uid, rawNode := range doc.Nodes {
		var n struct {
			Schema string `json:"schema"`
			Alias  string `json:"alias"`
			Name   string `json:"name"`
		}
		if json.Unmarshal(rawNode, &n) != nil {
			continue
		}
		table := n.Alias
		if table == "" {
			table = n.Name
		}
		out[uid] = strings.ToLower(n.Schema + "." + table)
	}
	return out
}
