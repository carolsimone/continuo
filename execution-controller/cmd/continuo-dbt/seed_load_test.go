package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --seed-load names the engine whose seed load macro continuo-dbt adds; it
// knows only trino, so any other engine, a newer continuo's, is a usage error,
// and --project-dir is read with it as with --full-refresh.
func TestParseArgs_ReadsTheSeedLoadOfTrinoOnly(t *testing.T) {
	got, err := parseArgs([]string{"--workdir=/work", "--seed-load=trino", "--project-dir=dbt", "--", "dbt", "seed"})
	require.NoError(t, err)
	assert.Equal(t, options{workdir: "/work", workdirSet: true, seedLoad: "trino", projectDir: "dbt", command: []string{"dbt", "seed"}}, got)

	for _, argv := range [][]string{
		{"--workdir=/work", "--seed-load=duckdb", "--", "dbt", "seed"},
		{"--workdir=/work", "--project-dir=dbt", "--", "dbt", "seed"},
	} {
		_, err := parseArgs(argv)
		var usage usageError
		assert.True(t, errors.As(err, &usage), "%v: %v", argv, err)
	}
}

// A macro file defines a macro by name and a materialization for the adapter
// it names among its arguments, in any order, or for every adapter; nothing
// inside a Jinja comment counts.
func TestDefinitions_ReadMacrosAndMaterializationsOutsideComments(t *testing.T) {
	got := definitions([]byte(`{% macro helper(x) %}{% endmacro %}
{%- materialization seed, supported_languages=['sql'], adapter="trino" -%}{% endmaterialization %}
{% materialization table, default %}{% endmaterialization %}
{# {% macro hidden() %}{% endmacro %} #}`))
	assert.Equal(t, map[definition]bool{
		{macroKind, "helper", ""}:                 true,
		{materializationKind, "seed", "trino"}:    true,
		{materializationKind, "table", "default"}: true,
	}, got)
	assert.True(t, definitions([]byte(trinoSeedLoadMacro))[definition{materializationKind, "seed", "trino"}],
		"the seed load macro is a seed materialization for trino")
}

// realPath resolves every symlink of the part of a path that exists and keeps
// the rest as written, so a macro path not made yet is still placed.
func TestRealPath_ResolvesTheExistingPartOfAPath(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "real"), 0o750))
	require.NoError(t, os.Symlink(filepath.Join(root, "real"), filepath.Join(root, "link")))

	assert.Equal(t, filepath.Join(root, "real", "macros", "new"), realPath(filepath.Join(root, "link", "macros", "new")))
	assert.Equal(t, filepath.Join(root, "real"), realPath(filepath.Join(root, "link")))
}

// The macro's own refusal is the text after its prefix, on its line, without
// the end of dbt-trino's error.
func TestRefusalText_IsTheMacrosOwnWords(t *testing.T) {
	msg := "Database Error in seed fx (seeds/fx.csv)\n  TrinoUserError(type=USER_ERROR, name=GENERIC_USER_ERROR," +
		` message="continuo seed load: a value of "code" is longer than 3 characters", query_id=20261203_2)` + "\n  > in macro x"
	assert.Equal(t, `a value of "code" is longer than 3 characters`, refusalText(msg))
}

// A workdir inside the project directory would copy the copy into itself.
func TestCheckWorkdir_RefusesAWorkdirInsideTheProject(t *testing.T) {
	var u unloadable
	assert.True(t, errors.As(checkWorkdir("/", "/work"), &u))
	assert.True(t, errors.As(checkWorkdir("/project", "/project/work"), &u))
	assert.NoError(t, checkWorkdir("/project", "/work"))
	assert.NoError(t, checkWorkdir("/project", "/projects/work"), "a sibling whose name starts like the project is outside it")
}

// dbt loads the project DBT_PROJECT_DIR names when the command names no
// --project-dir: inside the image's working directory it is found in the copy,
// anywhere else dbt would load the seed without the macros.
func TestProjectDBTLoads_PointsDbtProjectDirAtTheCopy(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	source, projectCopy := filepath.Join(root, "image"), filepath.Join(root, "work", "image")
	require.NoError(t, os.MkdirAll(filepath.Join(source, "dbt"), 0o750))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "elsewhere"), 0o750))

	for declared, want := range map[string]string{
		filepath.Join(source, "dbt"): filepath.Join(projectCopy, "dbt"),
		"dbt":                        filepath.Join(projectCopy, "dbt"),
		"":                           projectCopy,
	} {
		got, err := projectDBTLoads(source, projectCopy, "", declared)
		require.NoError(t, err, declared)
		assert.Equal(t, want, got, declared)
	}
	got, err := projectDBTLoads(source, projectCopy, "dbt", filepath.Join(root, "elsewhere"))
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(projectCopy, "dbt"), got, "--project-dir wins over DBT_PROJECT_DIR, as in dbt")

	for _, declared := range []string{filepath.Join(root, "elsewhere"), "../elsewhere", filepath.Join(root, "missing")} {
		_, err := projectDBTLoads(source, projectCopy, "", declared)
		var u unloadable
		assert.True(t, errors.As(err, &u), "%s: %v", declared, err)
	}
}

// A seed load refuses, before dbt, a macro path dbt would not read as written
// or the copy does not hold, naming seed_load_refused through run.
func TestCheckedMacroPaths_RefusesTemplatedAndOutsidePaths(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	project := filepath.Join(root, "work", "project")
	for file, named := range map[string]string{
		`macro-paths: ["{{ env_var('M') }}"]`: "{{ env_var('M') }}",
		`macro-paths: ["../../shared"]`:       "../../shared",
		`macro-paths: ["/opt/macros"]`:        "/opt/macros",
	} {
		writeFiles(t, project, map[string]string{"dbt_project.yml": "name: finance\n" + file + "\n"})
		_, err := checkedMacroPaths(project, project)
		var u unloadable
		require.True(t, errors.As(err, &u), "%s: %v", file, err)
		assert.True(t, strings.HasPrefix(u.message, "macro-paths names "+named), u.message)
		assert.Equal(t, refusal{seedLoadRefused, u.message}, asRefusal(err, options{seedLoad: "trino"}))
		assert.Equal(t, refusal{emptyRunRefused, u.message}, asRefusal(err, options{emptyRun: "/e.sql"}))
		assert.Equal(t, err, asRefusal(err, options{}), "a run that changes nothing dbt loads keeps it a plain failure")
	}
}

// seedRunResults writes dbt's run results for project, holding results.
func seedRunResults(t *testing.T, project string, results []map[string]any) {
	t.Helper()
	writeRunResults(t, project, map[string]any{"results": results}, nil)
}

// After a load dbt finished, every seed must carry the macro's mark; run
// results that are missing or cannot be read cannot tell, so they are refused
// the same way.
func TestCheckSeedLoadMacroUsed_RequiresTheMarkOnEverySeed(t *testing.T) {
	t.Setenv("DBT_TARGET_PATH", "")
	project := t.TempDir()
	var refused refusal

	seedRunResults(t, project, []map[string]any{{"unique_id": "seed.f.fx", "status": "success",
		"adapter_response": map[string]any{"_message": "INSERT 2 (continuo seed load)"}}})
	assert.NoError(t, checkSeedLoadMacroUsed(project))

	seedRunResults(t, project, []map[string]any{{"unique_id": "seed.f.fx", "status": "success",
		"adapter_response": map[string]any{"_message": "INSERT 2"}}})
	require.True(t, errors.As(checkSeedLoadMacroUsed(project), &refused))
	assert.Equal(t, seedLoadMacroUnused, refused.reason)
	assert.True(t, strings.HasPrefix(refused.message, "dbt loaded the seed seed.f.fx without continuo's seed load macro"), refused.message)

	writeFiles(t, project, map[string]string{"target/run_results.json": "[]"})
	require.True(t, errors.As(checkSeedLoadMacroUsed(project), &refused))
	assert.True(t, strings.HasPrefix(refused.message, "dbt's run results cannot be read ("), refused.message)

	require.NoError(t, os.Remove(filepath.Join(project, "target", "run_results.json")))
	require.True(t, errors.As(checkSeedLoadMacroUsed(project), &refused))
	assert.True(t, strings.HasPrefix(refused.message, "dbt wrote no run_results.json in "), refused.message)
	assert.True(t, strings.HasSuffix(refused.message, "; check that the seed command runs dbt with the DBT_TARGET_PATH it is given"), refused.message)
}

// After a load dbt failed, continuo-dbt names a catalog that cannot replace a
// table and the macro's own refusals; any other failure, and run results it
// cannot read or find, name nothing, so dbt's exit status stands.
func TestExplainFailedSeedLoad_NamesWhatTheRunResultsTell(t *testing.T) {
	t.Setenv("DBT_TARGET_PATH", "")
	project := t.TempDir()
	failed := func(message string) []map[string]any {
		return []map[string]any{{"unique_id": "seed.f.fx", "status": "error", "message": message,
			"relation_name": `"memory"."analytics"."fx"`}}
	}
	var refused refusal

	seedRunResults(t, project, failed(`TrinoUserError(type=USER_ERROR, name=NOT_SUPPORTED, message="This connector does not support replacing tables", query_id=q)`))
	require.True(t, errors.As(explainFailedSeedLoad(project), &refused))
	assert.Equal(t, seedTableReplaceUnsupported, refused.reason)
	assert.True(t, strings.HasPrefix(refused.message, "the catalog of analytics.fx cannot replace a table"), refused.message)

	seedRunResults(t, project, failed(`message="continuo seed load: the CSV of x has the columns a", query_id=q)`))
	require.True(t, errors.As(explainFailedSeedLoad(project), &refused))
	assert.Equal(t, refusal{seedLoadRefused, "the CSV of x has the columns a"}, refused)

	seedRunResults(t, project, failed(`TrinoUserError(name=INVALID_CAST_ARGUMENT, message="Cannot cast 'abc' to INT")`))
	assert.NoError(t, explainFailedSeedLoad(project))

	writeFiles(t, project, map[string]string{"target/run_results.json": "not json"})
	assert.NoError(t, explainFailedSeedLoad(project))
	require.NoError(t, os.Remove(filepath.Join(project, "target", "run_results.json")))
	assert.NoError(t, explainFailedSeedLoad(project))
}

// A project defining what the seed load macro defines stops before dbt,
// naming the definition and the file; with both macros asked for, the full
// refresh macro's conflict is named first.
func TestAddMacros_RefusesAProjectDefiningASeedMaterializationForTrino(t *testing.T) {
	project := t.TempDir()
	writeFiles(t, project, map[string]string{"dbt_project.yml": "name: finance\n",
		"macros/loads/seed.sql": "{% materialization seed, adapter='trino' %}{% endmaterialization %}\n"})

	err := addMacros(project, project, macroSet{seedLoad: true})
	var refused refusal
	require.True(t, errors.As(err, &refused), "%v", err)
	assert.Equal(t, refusal{seedLoadMacroConflict, "the project already defines a seed materialization for the trino" +
		" adapter (macros/loads/seed.sql), so continuo cannot add its seed load macro, which loads the seed without" +
		" dropping its table; remove it from the project: continuo loads every seed on Trino with its own"}, refused)

	helper := t.TempDir()
	writeFiles(t, helper, map[string]string{"dbt_project.yml": "name: finance\n",
		"macros/cast.sql": "{% macro continuo_trino_seed_load_cast(column, type) %}{% endmacro %}\n"})
	require.True(t, errors.As(addMacros(helper, helper, macroSet{seedLoad: true}), &refused))
	assert.True(t, strings.HasPrefix(refused.message, "the project already defines a macro named continuo_trino_seed_load_cast"+
		" (macros/cast.sql)"), refused.message)

	writeFiles(t, project, map[string]string{"macros/fr.sql": "{% macro should_full_refresh() %}{% endmacro %}\n"})
	require.True(t, errors.As(addMacros(project, project, macroSet{fullRefresh: true, seedLoad: true}), &refused))
	assert.Equal(t, macroConflict, refused.reason)
}

// Both macros go into the first macro path of one copy, each under a file name
// the project does not use.
func TestAddMacros_WritesBothMacros(t *testing.T) {
	t.Setenv("DBT_TARGET_PATH", "")
	project := t.TempDir()
	writeFiles(t, project, map[string]string{"dbt_project.yml": "name: finance\n",
		"macros/continuo_seed_load.sql": "-- the team's own\n", "macros/seed.sql": "{% materialization seed, default %}{% endmaterialization %}\n"})

	require.NoError(t, addMacros(project, project, macroSet{fullRefresh: true, seedLoad: true}))

	assert.Contains(t, readFile(t, filepath.Join(project, "macros", "continuo_full_refresh.sql")), "macro should_full_refresh()")
	assert.Equal(t, "-- the team's own\n", readFile(t, filepath.Join(project, "macros", "continuo_seed_load.sql")))
	assert.Equal(t, trinoSeedLoadMacro, readFile(t, filepath.Join(project, "macros", "continuo_seed_load_1.sql")))
}
