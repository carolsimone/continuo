package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"gopkg.in/yaml.v3"
)

// emptyRunRefused is the failure_reason value the empty run names on the
// termination message.
const emptyRunRefused = pkgmodel.FailureReasonEmptyRunRefused

// hooksAndGrantsOff are the macros the empty run adds to the project: dbt's
// materializations run a node's hooks through run_hooks and its grants through
// apply_grants, and both do nothing here. A materialization calls run_hooks
// before it builds, so run_hooks also stops every node but r's: a project's
// command can select more (narrowed), and those would run their own SQL. One the
// project put in the place of dbt's may not call it.
func (r emptyRun) hooksAndGrantsOff() string {
	return `{#- continuo's empty run. continuo-dbt adds this file to a copy of the
    project for one release check, in which no hook and no grant runs. -#}
{% macro run_hooks(hooks, inside_transaction=True) %}{% if model.unique_id != ` + jinjaString(r.node) + ` %}` +
		`{{ exceptions.raise_compiler_error("continuo stopped " ~ model.unique_id ~ ` +
		jinjaString(" before dbt built it: this step of the release check builds only "+r.node) + `) }}{% endif %}{% endmacro %}
{% macro apply_grants(relation, grant_config, should_revoke=True) %}{% endmacro %}
`
}

// createSchemaMacro is the name of the macro dbt creates a schema with.
const createSchemaMacro = "create_schema"

// onlyTheCandidateSchema is the macro the empty run adds to a project that has
// no create_schema of its own. dbt creates the schema of each node it selects
// before it renders one, so before withSQL can stop a node the project puts
// elsewhere: this one creates the candidate schema alone. For another schema it
// runs a statement that does nothing, since dbt commits after the macro.
func (r emptyRun) onlyTheCandidateSchema() string {
	return `{% macro ` + createSchemaMacro + `(relation) %}{% if not relation.schema or ` + r.inCandidateSchema("relation") + ` %}` +
		`{{ return(adapter.dispatch("` + createSchemaMacro + `", "dbt")(relation)) }}{% endif %}{% call statement("no_schema") %}select 1{% endcall %}{% endmacro %}
`
}

const (
	// databaseMacro is the name of the macro dbt asks for the database of each
	// node, whatever names one: the node's settings, by any name the adapter has
	// for a database, those of the project, or a dbt catalog.
	databaseMacro = "generate_database_name"
	// ownDatabaseMacro is the name the databaseMacro of a project or a package
	// gets in the copy.
	ownDatabaseMacro = "continuo_own_" + databaseMacro
	// defaultDatabaseMacro is the version of databaseMacro that dbt's own asks
	// when the project has none for its adapter.
	defaultDatabaseMacro = "default__" + databaseMacro
)

// databaseMacroVersions are the versions of databaseMacro that dbt's own can ask
// in a project.
var databaseMacroVersions = map[definition]bool{
	{macroKind, defaultDatabaseMacro, ""}:         true,
	{macroKind, "postgres__" + databaseMacro, ""}: true,
	{macroKind, "trino__" + databaseMacro, ""}:    true,
	{macroKind, "duckdb__" + databaseMacro, ""}:   true,
}

// inTheProfilesDatabase is a macro named name that dbt asks for the database of
// a node. It puts r's node in the one the project's profile names, where the
// candidate schema lies. For every other node it asks others, a Jinja expression
// that is the macro it takes the place of.
func (r emptyRun) inTheProfilesDatabase(name, others string) string {
	return `{% macro ` + name + `(custom_database_name=none, node=none) %}{% if node and node.unique_id == ` + jinjaString(r.node) +
		` %}{{ return(target.database) }}{% endif %}{{ return(` + others + `(custom_database_name, node)) }}{% endmacro %}
`
}

// inCandidateSchema is the Jinja test that relation, a Jinja variable, lies in
// the candidate schema of the database the project's profile names.
func (r emptyRun) inCandidateSchema(relation string) string {
	return "(" + relation + ".schema | lower == " + jinjaString(strings.ToLower(r.schema)) +
		" and (" + relation + ".database or target.database) | lower == target.database | lower)"
}

const emptyRunFileStem = "continuo_empty_run"

// projectHooks are the settings of a dbt_project.yml whose hooks dbt runs
// itself, without run_hooks.
var projectHooks = []string{"on-run-start", "on-run-end"}

// emptyRun is one node dbt runs with SQL that returns no row, in place of the
// node's own.
type emptyRun struct {
	// node is the node's dbt unique_id, <kind>.<packageName>.<name>.
	node                    string
	kind, packageName, name string
	// file is the node's file, relative to the folder of its package.
	file string
	// sql is the SQL dbt runs, and schema the candidate schema it builds in.
	sql, schema string
}

// readEmptyRun is the empty run opts ask for.
func readEmptyRun(opts options) (emptyRun, error) {
	r := emptyRun{node: opts.node, file: opts.nodeFile, schema: os.Getenv("DBT_TARGET_SCHEMA")}
	if r.schema == "" {
		return emptyRun{}, errors.New("DBT_TARGET_SCHEMA names no candidate schema, so dbt would build the node in production")
	}
	sql, err := os.ReadFile(opts.emptyRun) //nolint:gosec // G304: the SQL the step before this one wrote
	if err != nil {
		return emptyRun{}, fmt.Errorf("cannot read the node's SQL: %w", err)
	}
	r.sql = string(sql)
	parts := strings.SplitN(r.node, ".", 3)
	if len(parts) != 3 || (parts[0] != "model" && parts[0] != "snapshot") {
		return emptyRun{}, unloadable{r.node + " is no model or snapshot of a dbt project"}
	}
	r.kind, r.packageName, r.name = parts[0], parts[1], parts[2]
	if path.Ext(r.file) == ".py" {
		return emptyRun{}, unloadable{r.node + " is a dbt model written in Python, which continuo cannot run with no rows"}
	}
	return r, nil
}

// prepare changes project, the project dbt loads in projectCopy, so that
// command, a dbt command on the node, runs r's SQL in the candidate schema, and
// no hook and no grant. It returns the command to run.
func (r emptyRun) prepare(project, projectCopy string, command []string) ([]string, error) {
	packages, err := installedPackages(project)
	if err != nil {
		return nil, err
	}
	folder, err := r.packageFolder(project, packages)
	if err != nil {
		return nil, err
	}
	file, ok := pathWithin(folder, r.file)
	if !ok {
		return nil, unloadable{"the file of " + r.node + ", " + r.file + ", is outside its dbt project"}
	}
	if info, err := os.Stat(file); err != nil || !info.Mode().IsRegular() {
		return nil, unloadable{"the image's dbt project holds no file " + r.file + ", which declares " + r.node}
	}
	if err := bringIntoCopy(projectCopy, file); err != nil {
		return nil, err
	}
	if err := r.replaceMacros(project, folder, projectCopy); err != nil {
		return nil, err
	}
	for _, p := range append([]dbtPackage{{folder: project}}, packages...) {
		if err := removeProjectHooks(p.folder, projectCopy); err != nil {
			return nil, err
		}
	}
	defining, err := r.rewriteNode(folder, file)
	if err != nil {
		return nil, err
	}
	return r.narrowed(command, defining), removeIfPresent(runResultsPath(project))
}

// selectOptions are the options of dbt that take a selection.
var selectOptions = []string{"--select", "-s", "--models", "--model", "-m"}

// narrowed is command with each part of dbt's selections cut down to the node:
// the part must also match the node's name, its package and file, the file that
// defines it. A name alone can select more, since every node of a folder, or of a
// package, of that name matches it too. dbt renders the text of every node it
// selects, with the queries in it, before hooksAndGrantsOff can stop it, and skips
// a node that reads a stopped one.
//
// The options before dbt are those of the program that starts it, such as python
// -m dbt.cli.main. In a command that names no dbt, only a selection that is the
// node's name alone is known to be one. A selection a script holds, or a file
// whose name dbt would read as more than a name, stays as it is.
func (r emptyRun) narrowed(command []string, file string) []string {
	name := filepath.Base(file)
	if strings.ContainsAny(name, " ,*?[]") {
		return command
	}
	var isDbt bool
	onlyTheNode := func(selection string) string {
		if !isDbt && selection != r.name {
			return selection
		}
		parts := strings.Fields(selection)
		for i, part := range parts {
			if part != r.name {
				part += "," + r.name
			}
			parts[i] = part + ",package:" + r.packageName + ",file:" + name
		}
		return strings.Join(parts, " ")
	}
	out := slices.Clone(command)
	isSelection := false
	for i, arg := range out {
		option, value, joined := strings.Cut(arg, "=")
		switch selects := slices.Contains(selectOptions, option); {
		case !isDbt && (path.Base(arg) == "dbt" || arg == "dbt.cli.main"):
			isDbt, isSelection = true, false
		case selects && joined:
			out[i] = option + "=" + onlyTheNode(value)
			isSelection = isDbt
		case strings.HasPrefix(arg, "-"):
			isSelection = selects
		case isSelection:
			out[i] = onlyTheNode(arg)
			// dbt reads every argument up to the next option as one more value.
			isSelection = isDbt
		}
	}
	return out
}

// nodeFailure is dbt failing on the node of an empty run: the status it exited
// with, and its own message of the node, below what sizeAdvice says of it.
type nodeFailure struct {
	status  int
	message string
}

func (f nodeFailure) Error() string { return "dbt failed on the node: " + f.message }

// printFailure prints why the empty run of node failed as a result block, which
// the worker cuts out of the container's log and gives execution-controller as
// the failure of the attempt. reason is empty when continuo names none.
func printFailure(node string, reason pkgmodel.FailureReason, message string) {
	fmt.Print("\n" + validationresult.Block(validationresult.Result{Status: "error", Message: message, Failures: 1, UniqueID: node,
		Reason: string(reason)}))
}

// ended is the exit status of the empty run whose dbt, run by command, exited
// with status: 0 when dbt's run results for project say it built the node, even
// when dbt failed for a node hooksAndGrantsOff stopped, else status, with a
// nodeFailure when dbt says why the node failed. It refuses when dbt ran other
// SQL than r's for the node, so on another project than the copy, and when dbt
// exited with 0 and does not say that it built the node: its results do not hold
// it, so the command selected none, or dbt left no results it can read. A dbt that
// failed and left none decides by its status.
func (r emptyRun) ended(project string, command []string, status int) (int, error) {
	results, relations, err := loadRunResults(project)
	if err != nil && status == 0 {
		return 0, refusal{emptyRunRefused, "dbt ran without an error, and continuo cannot tell whether it built " + r.node + ": " +
			err.Error() + "; the project's command must let dbt write its run results in the DBT_TARGET_PATH it is given, so it must not name" +
			" --no-write-json (" + strings.Join(command, " ") + ")"}
	}
	if err != nil {
		logger.Warn("cannot read dbt's run results, so dbt's exit status decides", "error", err)
		return status, nil
	}
	for _, result := range results {
		if result.UniqueID != r.node {
			continue
		}
		if result.CompiledCode != "" && strings.TrimSpace(result.CompiledCode) != strings.TrimSpace(r.sql) {
			return 0, refusal{emptyRunRefused, "the project's command ran dbt on another project than the copy continuo made" +
				" for the release check, so " + r.node + " was built with its rows and its hooks; the command must run dbt in the" +
				" directory it starts in, or name a relative --project-dir (" + strings.Join(command, " ") + ")"}
		}
		if result.Status == "success" {
			return 0, nil
		}
		// A script can end with 0 after a dbt that failed.
		failed := max(status, 1)
		if result.Message == "" {
			return failed, nil
		}
		message := result.Message
		if advice := sizeAdvice(r.table(result, relations), message); advice != "" {
			message = advice + "\n\n" + message
		}
		return 0, nodeFailure{failed, message}
	}
	if status == 0 {
		return 0, refusal{emptyRunRefused, "dbt ran without an error and did not build " + r.node +
			": the project's command does not select it (" + strings.Join(command, " ") + ")"}
	}
	return status, nil
}

// table is the name of the table r's node builds: as result, dbt's own of the
// node, or relations, those of dbt's manifest, name it, else the node's name.
func (r emptyRun) table(result runResult, relations map[string]string) string {
	if _, table, named := strings.Cut(result.relation(relations), "."); named {
		return table
	}
	return r.name
}

// packageFolder is the folder of the node's package: project, or the one of
// the installed packages with the package's name.
func (r emptyRun) packageFolder(project string, packages []dbtPackage) (string, error) {
	name, err := projectName(project)
	if err != nil {
		return "", err
	}
	if name == r.packageName {
		return project, nil
	}
	for _, p := range packages {
		if p.name == r.packageName {
			return p.folder, nil
		}
	}
	return "", unloadable{"the image's dbt project is named " + name + " and has no installed package named " +
		r.packageName + ", which declares " + r.node}
}

// replaceMacros puts continuo's macros in the place of dbt's: hooksAndGrantsOff,
// inTheProfilesDatabase, and onlyTheCandidateSchema unless project has a
// create_schema macro itself. dbt looks a macro up in the node's own package,
// folder, then in project. So replaceMacros refuses when either defines a macro
// of hooksAndGrantsOff, and inTheProfilesDatabase goes into the package too when
// that has a databaseMacro of its own, which dbt asks from version 1.6 on.
func (r emptyRun) replaceMacros(project, folder, projectCopy string) error {
	paths, err := checkedMacroPaths(project, projectCopy)
	if err != nil {
		return err
	}
	if err := r.refuseOwnMacros("the project", project, project, paths); err != nil {
		return err
	}
	if folder != project {
		own, err := checkedMacroPaths(folder, projectCopy)
		if err != nil {
			return err
		}
		if err := r.refuseOwnMacros("the package "+r.packageName, project, folder, own); err != nil {
			return err
		}
		if renamed, err := renameDatabaseMacro(projectCopy, folder, own); err != nil {
			return err
		} else if renamed {
			if err := addEmptyRunMacros(folder, own, r.inTheProfilesDatabase(databaseMacro, ownDatabaseMacro)); err != nil {
				return err
			}
		}
	}
	database, err := r.projectsDatabaseMacro(project, projectCopy, paths)
	if err != nil {
		return err
	}
	macros := r.hooksAndGrantsOff() + database
	_, own, err := firstDefined(project, paths, r.onlyTheCandidateSchema())
	if err != nil {
		return err
	}
	if own == nil {
		macros += r.onlyTheCandidateSchema()
	}
	return addEmptyRunMacros(project, paths, macros)
}

// addEmptyRunMacros writes macros into the first of paths, the macro paths of
// folder.
func addEmptyRunMacros(folder string, paths []string, macros string) error {
	dir := filepath.Join(folder, paths[0])
	if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: a macro path dbt reads, made as a shell's mkdir makes it
		return err
	}
	return writeMacro(dir, emptyRunFileStem, macros)
}

// projectsDatabaseMacro is the inTheProfilesDatabase of project. dbt parses the
// whole project again when a databaseMacro joins it or changes, so only a project
// that has one itself, or a version of one, gets that.
func (r emptyRun) projectsDatabaseMacro(project, projectCopy string, paths []string) (string, error) {
	if renamed, err := renameDatabaseMacro(projectCopy, project, paths); err != nil || renamed {
		return r.inTheProfilesDatabase(databaseMacro, ownDatabaseMacro), err
	}
	versions, err := filesDefining(project, paths, databaseMacroVersions)
	if err != nil || len(versions) > 0 {
		return r.inTheProfilesDatabase(databaseMacro, `adapter.dispatch("`+databaseMacro+`", "dbt")`), err
	}
	return r.inTheProfilesDatabase(defaultDatabaseMacro, "dbt."+defaultDatabaseMacro), nil
}

// renameDatabaseMacro names each databaseMacro that a file below paths of folder
// defines ownDatabaseMacro, and reports whether there is one.
func renameDatabaseMacro(projectCopy, folder string, paths []string) (bool, error) {
	wanted := definition{macroKind, databaseMacro, ""}
	found, err := filesDefining(folder, paths, map[definition]bool{wanted: true})
	if err != nil {
		return false, err
	}
	renamed := false
	for _, f := range found[wanted] {
		file := filepath.Join(folder, filepath.FromSlash(f))
		if err := bringIntoCopy(projectCopy, file); err != nil {
			return false, err
		}
		body, err := os.ReadFile(file) //nolint:gosec // G304: a macro file of the copy
		if err != nil {
			return false, err
		}
		text := string(body)
		for _, tag := range slices.Backward(jinjaTags(text)) {
			if tag.word == "macro" && tag.name == databaseMacro {
				text = text[:tag.start] + strings.Replace(text[tag.start:tag.end], databaseMacro, ownDatabaseMacro, 1) + text[tag.end:]
				renamed = true
			}
		}
		if err := replaceFile(file, text); err != nil {
			return false, err
		}
	}
	return renamed, nil
}

// refuseOwnMacros refuses when a file below paths of folder, the folder of
// owner, defines a macro of hooksAndGrantsOff; it names the file relative to
// project.
func (r emptyRun) refuseOwnMacros(owner, project, folder string, paths []string) error {
	d, files, err := firstDefined(folder, paths, r.hooksAndGrantsOff())
	if err != nil || files == nil {
		return err
	}
	for i, f := range files {
		files[i] = filepath.ToSlash(relativeTo(project, filepath.Join(folder, f)))
	}
	return refusal{emptyRunRefused, owner + " defines " + d.String() + " (" + strings.Join(files, ", ") +
		"), so continuo cannot keep a hook or a grant from running in a release check, which must change nothing but" +
		" its own tables; remove the macro, or give it another name"}
}

// dbtPackage is an installed package of a dbt project.
type dbtPackage struct{ folder, name string }

// installedPackages are the packages dbt loads with project: each folder of
// its package folder that holds a dbt_project.yml, but for those whose name
// starts with "__".
func installedPackages(project string) ([]dbtPackage, error) {
	installed := "dbt_packages"
	top, err := projectSettings(project)
	if err != nil {
		return nil, unloadable{err.Error()}
	}
	if v := withoutAlias(mappingValue(top, "packages-install-path", 0)); v != nil && isString(v) && v.Value != "" {
		installed = v.Value
	}
	if strings.Contains(installed, "{{") || strings.Contains(installed, "{%") {
		return nil, unloadable{"packages-install-path is " + installed + ", which dbt renders as Jinja, so continuo cannot" +
			" tell which packages dbt loads; write it as a plain path"}
	}
	if !filepath.IsAbs(installed) {
		installed = filepath.Join(project, installed)
	}
	entries, err := os.ReadDir(installed) //nolint:gosec // G304: the project's own package folder
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("cannot read the installed packages: %w", err)
	}
	var packages []dbtPackage
	for _, e := range entries {
		folder := filepath.Join(installed, e.Name())
		if strings.HasPrefix(e.Name(), "__") || !exists(filepath.Join(folder, projectFile)) {
			continue
		}
		name, err := projectName(folder)
		if err != nil {
			return nil, err
		}
		packages = append(packages, dbtPackage{folder: folder, name: name})
	}
	return packages, nil
}

// projectName is the name the dbt_project.yml of folder declares.
func projectName(folder string) (string, error) {
	top, err := projectSettings(folder)
	if err != nil {
		return "", unloadable{err.Error()}
	}
	if v := withoutAlias(mappingValue(top, "name", 0)); v != nil {
		return v.Value, nil
	}
	return "", nil
}

// removeProjectHooks takes the hooks dbt runs around a whole command out of
// the dbt_project.yml of folder, a project below projectCopy. A file that
// declares none stays as it is, since dbt parses the whole project again when
// one changes.
func removeProjectHooks(folder, projectCopy string) error {
	file := filepath.Join(folder, projectFile)
	top, err := projectSettings(folder)
	if err != nil {
		return unloadable{err.Error()}
	}
	var declared []string
	for _, hook := range projectHooks {
		if mappingValue(top, hook, 0) == nil {
			continue
		}
		declared = append(declared, hook)
		removeKey(top, hook)
		// A merge key still gives the hook; a list the file itself holds wins
		// over it.
		if mappingValue(top, hook, 0) != nil {
			top.Content = append(top.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: hook},
				&yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Style: yaml.FlowStyle})
		}
	}
	if len(declared) == 0 {
		return nil
	}
	if err := bringIntoCopy(projectCopy, file); errors.Is(err, errOutsideCopy) {
		return unloadable{file + " declares " + strings.Join(declared, " and ") + ", and lies outside the image's working" +
			" directory, the only directory continuo copies, so continuo cannot keep the hook from running in a release" +
			" check; keep the project's packages inside it"}
	} else if err != nil {
		return err
	}
	return replaceWithYAML(file, top)
}

// rewriteNode has the node's own file, in the folder of its package, run r's
// SQL, and returns the file that then defines the node.
func (r emptyRun) rewriteNode(folder, file string) (string, error) {
	raw, err := os.ReadFile(file) //nolint:gosec // G304: the node's file in the copy
	if err != nil {
		return "", err
	}
	text := string(raw)
	if r.kind == "model" {
		// dbt runs a microbatch model that has no table yet once per batch from
		// its begin date to now; from the present hour on that is one batch.
		begin := time.Now().UTC().Truncate(time.Hour).Format("2006-01-02T15:04:05")
		return file, replaceFile(file, r.withSQL(text, "begin="+jinjaString(begin)))
	}
	if ext := path.Ext(r.file); ext == ".yml" || ext == ".yaml" {
		return r.rewriteYAMLSnapshot(folder, file)
	}
	from, to, ok := snapshotBlock(text, r.name)
	if !ok {
		return "", r.noSuchSnapshot()
	}
	return file, replaceFile(file, text[:from]+r.snapshotWithSQL(text[from:to])+text[to:])
}

func (r emptyRun) noSuchSnapshot() error {
	return unloadable{"the file " + r.file + " of the image's dbt project holds no snapshot named " + r.name}
}

// snapshotWithSQL is withSQL for a snapshot. Its own target_schema and
// target_database, where a project may name them, are where dbt builds a
// snapshot, whatever generate_schema_name and generate_database_name say.
func (r emptyRun) snapshotWithSQL(text string) string {
	return r.withSQL(text, "target_schema="+jinjaString(r.schema)+", target_database=target.database")
}

// withSQL is the text of a node that runs r's SQL. dbt renders a node's text
// twice: while it parses the project, for its settings and for what it reads,
// which text still gives it, with settings, the arguments of a config call, set
// last; and when it runs the node, for the SQL, which is then r's alone, so
// nothing in text queries the warehouse. Before that SQL it stops dbt when the
// project puts the node outside the candidate schema, and takes the settings out
// that would touch more than the node's own table (settingsLeftOut).
func (r emptyRun) withSQL(text, settings string) string {
	return "{% if not execute %}" + text + "\n{{ config(" + settings + ") }}{% else %}" +
		"{% if not " + r.inCandidateSchema("this") + " %}{{ exceptions.raise_compiler_error(" +
		jinjaString("continuo stopped this release check before it built "+r.node+": the project puts it in ") +
		" ~ this.database ~ " + jinjaString(".") + " ~ this.schema ~ " + jinjaString(", not in ") + " ~ target.database ~ " +
		jinjaString("."+r.schema+", the candidate schema; the project's generate_schema_name macro must use DBT_TARGET_SCHEMA"+
			" when it is set, and its dbt_project.yml must name no target_schema or target_database for a snapshot of a package") + ") }}{% endif %}" +
		settingsLeftOut + "{% endif %}{{ " + jinjaString(r.sql) + " }}"
}

// settingsLeftOut is Jinja that takes out of the settings of the node dbt runs
// what reaches further than its own table. Its hooks and its grants go, for a
// materialization of the project's own that runs them itself, not through the
// macros of hooksAndGrantsOff. A foreign key would need a key the empty
// copy of an unchanged table has not, or lock production's table. On Trino a
// setting can name the folder or the schema of the table's rows, which is
// production's; dbt-trino writes a list of properties that is there but empty as
// SQL Trino refuses, so an empty one goes too. None of them changes a column.
const settingsLeftOut = `{% for left_out in [config.model.config.pre_hook, config.model.config.post_hook, config.model.config.grants] %}` +
	`{% do left_out.clear() %}{% endfor %}` +
	`{% set settings = config.model.config.extra %}{% do settings.pop("storage_uri", none) %}` +
	`{% for place in ["location", "external_location", "storage_schema"] %}` +
	`{% do (settings.get("properties") or {}).pop(place, none) %}{% endfor %}` +
	`{% if not settings.get("properties") %}{% do settings.pop("properties", none) %}{% endif %}` +
	`{% for constrained in [config.model] + (config.model.columns.values() | list) %}` +
	`{% for key in (constrained.constraints or []) | selectattr("type", "equalto", "foreign_key") | list %}` +
	`{% do constrained.constraints.remove(key) %}{% endfor %}{% endfor %}`

// jinjaString is text as a Jinja string literal of printable ASCII characters,
// with no character that could end the literal or start or end a Jinja tag.
func jinjaString(text string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, c := range text {
		switch {
		case c == '\n':
			b.WriteString(`\n`)
		case c == '\t':
			b.WriteString(`\t`)
		case c < ' ' || c == 0x7f || strings.ContainsRune(`"\{}%#`, c):
			fmt.Fprintf(&b, `\x%02x`, c)
		case c < 0x7f:
			b.WriteRune(c)
		case c <= 0xffff:
			fmt.Fprintf(&b, `\u%04x`, c)
		default:
			fmt.Fprintf(&b, `\U%08x`, c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// rewriteYAMLSnapshot writes the snapshot, which the YAML file declares over
// the relation it names, as a snapshot block of its own. dbt gives the block
// the settings the YAML still holds for a snapshot of its name. The block goes
// beside the YAML file, so the settings dbt_project.yml gives the folder
// reach it, or in the first snapshot path when dbt reads no snapshot block
// there. It returns the file of the block.
func (r emptyRun) rewriteYAMLSnapshot(folder, file string) (string, error) {
	top, err := yamlMapping(file)
	if err != nil {
		return "", unloadable{err.Error()}
	}
	var relation *yaml.Node
	if list := withoutAlias(mappingValue(top, "snapshots", 0)); list != nil && list.Kind == yaml.SequenceNode {
		for _, item := range list.Content {
			item = withoutAlias(item)
			if name := withoutAlias(mappingValue(item, "name", 0)); name != nil && name.Value == r.name {
				relation = withoutAlias(mappingValue(item, "relation", 0))
				removeKey(item, "relation")
			}
		}
	}
	if relation == nil {
		return "", r.noSuchSnapshot()
	}
	paths, err := pathSetting(folder, "snapshot-paths", "snapshots")
	if err != nil {
		return "", unloadable{err.Error()}
	}
	dir := filepath.Dir(file)
	inSnapshotPath := false
	for _, p := range paths {
		inSnapshotPath = inSnapshotPath || isWithin(filepath.Join(folder, p), dir)
	}
	if !inSnapshotPath {
		dir = filepath.Join(folder, paths[0])
		if err := os.MkdirAll(dir, 0o755); err != nil { //nolint:gosec // G301: a snapshot path dbt reads, made as a shell's mkdir makes it
			return "", err
		}
	}
	if err := replaceWithYAML(file, top); err != nil {
		return "", err
	}
	block := unusedMacroFile(dir, r.name)
	return block, writeMacro(dir, r.name, "{% snapshot "+r.name+" %}"+
		r.snapshotWithSQL("select * from {{ "+relation.Value+" }}")+"{% endsnapshot %}\n")
}

// errOutsideCopy is a file whose path leaves the copy of the project.
var errOutsideCopy = errors.New("the file is outside the copy of the project")

// bringIntoCopy makes file a file the program may write: each folder between
// projectCopy and file that is a symlink leading out of the copy becomes a
// copy of the folder it names. It returns errOutsideCopy for a file whose
// path does not start in projectCopy.
func bringIntoCopy(projectCopy, file string) error {
	if !isWithin(projectCopy, file) {
		return fmt.Errorf("%s: %w", file, errOutsideCopy)
	}
	root, dir := realPath(projectCopy), projectCopy
	for _, part := range strings.Split(filepath.Dir(relativeTo(projectCopy, file)), string(filepath.Separator)) {
		dir = filepath.Join(dir, part)
		target := realPath(dir)
		if isWithin(root, target) {
			continue
		}
		if err := os.Remove(dir); err != nil { //nolint:gosec // G703: dir is in the copy, a link checked above
			return err
		}
		if err := copyTree(target, dir); err != nil {
			return err
		}
	}
	return nil
}

// replaceFile puts a file that holds body, with the mode of the file at name,
// in its place, a symlink's included.
func replaceFile(name, body string) error {
	info, err := os.Stat(name) //nolint:gosec // G703: a file of the copy (bringIntoCopy)
	if err != nil {
		return err
	}
	if err := os.Remove(name); err != nil { //nolint:gosec // G703: a file of the copy (bringIntoCopy)
		return err
	}
	return os.WriteFile(name, []byte(body), permissions(info.Mode())) //nolint:gosec // G703: a file of the copy (bringIntoCopy)
}

// replaceWithYAML is replaceFile with the YAML of top, without its comments.
func replaceWithYAML(name string, top *yaml.Node) error {
	dropComments(top)
	body, err := yaml.Marshal(top)
	if err != nil {
		return err
	}
	return replaceFile(name, string(body))
}

func dropComments(n *yaml.Node) {
	n.HeadComment, n.LineComment, n.FootComment = "", "", ""
	for _, c := range n.Content {
		dropComments(c)
	}
}

// removeKey removes every entry of the mapping m, merged ones aside, whose key
// is the string name.
func removeKey(m *yaml.Node, name string) {
	m = withoutAlias(m)
	kept := m.Content[:0:0]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if key := withoutAlias(m.Content[i]); key != nil && isString(key) && key.Value == name {
			continue
		}
		kept = append(kept, m.Content[i], m.Content[i+1])
	}
	m.Content = kept
}
