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

	"gopkg.in/yaml.v3"
)

// fullRefreshMacro is continuo's full refresh macro, which the full refresh
// step adds to a copy of the project for one task.
const fullRefreshMacro = `{#- continuo's full refresh macro. continuo-dbt adds this file to a copy of
    the project for one task: an operator's full refresh of a seed whose
    +full_refresh: false keeps its table on every other load. It answers yes
    for the seed whose relation CONTINUO_FULL_REFRESH_RELATION names
    (<schema>.<table>, lower case), so dbt drops and creates the seed's table,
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
	definesTheMacro = regexp.MustCompile(`\{%-?\s*macro\s+should_full_refresh\s*\(`)
	jinjaComment    = regexp.MustCompile(`(?s)\{#.*?#\}`)
)

func lower(s string) string { return strings.ToLower(s) }

// addFullRefreshMacro adds continuo's full refresh macro to project: it
// refuses a project that already defines a macro named should_full_refresh,
// writes the macro into the project's first macro path under a file name the
// project does not use, and removes the run results a previous dbt command
// left, so the check reads only those of the command it runs.
func addFullRefreshMacro(project string) error {
	paths, err := macroPaths(project)
	if err != nil {
		return err
	}
	found, err := filesDefiningTheMacro(project, paths)
	if err != nil {
		return err
	}
	if len(found) > 0 {
		return refusal{macroConflict, "the project already defines a macro named should_full_refresh (" + strings.Join(found, ", ") +
			"), so continuo cannot add its full refresh macro; remove that macro, or set +full_refresh: true on the seed"}
	}
	dir := filepath.Join(project, paths[0])
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(unusedMacroFile(dir), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644) //nolint:gosec // G302,G304: a macro file of the copy, which dbt reads
	if err != nil {
		return err
	}
	if _, err := f.WriteString(fullRefreshMacro); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return removeIfPresent(runResultsPath(project))
}

// macroPaths are the macro paths project's dbt_project.yml declares, a single
// path or a list of them, and ["macros"] when it declares none.
func macroPaths(project string) ([]string, error) {
	path := filepath.Join(project, "dbt_project.yml")
	raw, err := os.ReadFile(path) //nolint:gosec // G304: the project's own dbt_project.yml
	if err != nil {
		return nil, fmt.Errorf("%s cannot be read (%w)", path, err)
	}
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%s cannot be read (it is not valid YAML: %s)", path, strings.ReplaceAll(err.Error(), "\n", " "))
	}
	var declared []any
	if m, ok := doc.(map[string]any); ok {
		switch v := m["macro-paths"].(type) {
		case string:
			declared = []any{v}
		case []any:
			declared = v
		}
	}
	var paths []string
	for _, p := range declared {
		if s, ok := p.(string); ok && strings.TrimSpace(s) != "" {
			paths = append(paths, s)
		}
	}
	if len(paths) == 0 {
		return []string{"macros"}, nil
	}
	return paths, nil
}

// filesDefiningTheMacro are the .sql files under paths of project, relative to
// project and sorted, that define a macro named should_full_refresh outside a
// Jinja comment.
func filesDefiningTheMacro(project string, paths []string) ([]string, error) {
	var found []string
	for _, root := range paths {
		err := filepath.WalkDir(filepath.Join(project, root), func(p string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".sql") {
				return nil
			}
			body, err := os.ReadFile(p) //nolint:gosec // G304: a macro file of the project
			if err != nil {
				return err
			}
			if definesTheMacro.Match(jinjaComment.ReplaceAll(body, nil)) {
				rel, err := filepath.Rel(project, p)
				if err != nil {
					return err
				}
				found = append(found, filepath.ToSlash(rel))
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	sort.Strings(found)
	return found, nil
}

// unusedMacroFile is the first of continuo_full_refresh.sql,
// continuo_full_refresh_1.sql, ... that dir does not hold, so no project file
// is overwritten.
func unusedMacroFile(dir string) string {
	candidate := filepath.Join(dir, macroFileStem+".sql")
	for n := 1; exists(candidate); n++ {
		candidate = filepath.Join(dir, macroFileStem+"_"+strconv.Itoa(n)+".sql")
	}
	return candidate
}

func exists(p string) bool {
	_, err := os.Lstat(p)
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

// checkTableCreated refuses, as seed_full_refresh_kept_table, unless dbt's run
// results report CREATE for the seed relation names: dbt dropped and created
// its table rather than inserting into it.
func checkTableCreated(project, relation string) error {
	path := runResultsPath(project)
	if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
		return refusal{keptTable, "dbt wrote no run_results.json in " + filepath.Dir(path) +
			", so continuo cannot tell whether it dropped the table of " + relation +
			"; check the table and the views below it, and that the seed command runs dbt with the DBT_TARGET_PATH it is given"}
	}
	results, err := readRunResults(path)
	if err != nil {
		return refusal{keptTable, "dbt's run results cannot be read (" + err.Error() + "), so continuo cannot tell whether it dropped the table of " +
			relation + "; check the table and the views below it"}
	}
	relations := relationsByNode(filepath.Join(filepath.Dir(path), "manifest.json"))
	for _, r := range results {
		if !strings.HasPrefix(r.UniqueID, "seed.") || r.relation(relations) != relation {
			continue
		}
		code := r.code()
		if code != "CREATE" {
			if code == "" {
				code = "no code"
			}
			return refusal{keptTable, "dbt kept the table of " + relation + " and only inserted its rows (" + code +
				"): the full refresh macro did not reach dbt, so the table was not dropped"}
		}
		return nil
	}
	return refusal{keptTable, "dbt's run results hold no result for the seed " + relation}
}

// runResult is the part of one result of dbt's run_results.json the check reads.
type runResult struct {
	UniqueID        string          `json:"unique_id"`
	RelationName    string          `json:"relation_name"`
	Message         string          `json:"message"`
	AdapterResponse json.RawMessage `json:"adapter_response"`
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
		return lower(strings.Join(parts[len(parts)-2:], "."))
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
// lower case, by unique_id; empty when the manifest cannot be read.
func relationsByNode(manifestPath string) map[string]string {
	raw, err := os.ReadFile(manifestPath) //nolint:gosec // G304: the manifest dbt wrote
	if err != nil {
		return nil
	}
	var doc struct {
		Nodes map[string]struct {
			Schema string `json:"schema"`
			Alias  string `json:"alias"`
			Name   string `json:"name"`
		} `json:"nodes"`
	}
	if json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	out := make(map[string]string, len(doc.Nodes))
	for uid, n := range doc.Nodes {
		table := n.Alias
		if table == "" {
			table = n.Name
		}
		out[uid] = lower(n.Schema + "." + table)
	}
	return out
}
