package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMacroPaths_ReadsTheProjectsMacroPathsInEachYamlForm(t *testing.T) {
	for name, file := range map[string]string{
		"flow list":                    "name: finance\nmacro-paths: [\"custom_macros\", 'shared']\n",
		"block list":                   "name: finance\nmacro-paths:\n  - custom_macros  # the team's\n  - \"shared\"\nseeds:\n  finance: {}\n",
		"flow list over several lines": "name: finance\nmacro-paths: [\n  \"custom_macros\",  # the team's\n  'shared'\n]\n",
	} {
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"dbt_project.yml": file})
		got, err := macroPaths(dir)
		require.NoError(t, err, name)
		assert.Equal(t, []string{"custom_macros", "shared"}, got, name)
	}
}

func TestMacroPaths_DefaultsToMacros(t *testing.T) {
	for _, file := range []string{"name: finance\n", "name: finance\nmacro-paths: []\n", "name: finance\nmacro-paths: [\"\", 3]\n", "[]\n"} {
		dir := t.TempDir()
		writeFiles(t, dir, map[string]string{"dbt_project.yml": file})
		got, err := macroPaths(dir)
		require.NoError(t, err, file)
		assert.Equal(t, []string{"macros"}, got, file)
	}
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"dbt_project.yml": "macro-paths: shared\n"})
	got, err := macroPaths(dir)
	require.NoError(t, err)
	assert.Equal(t, []string{"shared"}, got, "a single path")
}

func TestMacroPaths_RefusesADbtProjectYmlItCannotRead(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"dbt_project.yml": "name: [finance\n"})
	_, err := macroPaths(dir)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dbt_project.yml cannot be read (it is not valid YAML")

	_, err = macroPaths(t.TempDir())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dbt_project.yml cannot be read")
}

func TestAddFullRefreshMacro_WritesTheMacroIntoTheFirstMacroPathAndRemovesOldRunResults(t *testing.T) {
	project := t.TempDir()
	writeFiles(t, project, map[string]string{"dbt_project.yml": "macro-paths: [custom, shared]\n",
		"target/run_results.json": `{"results":[]}`})
	t.Setenv("DBT_TARGET_PATH", "")

	require.NoError(t, addFullRefreshMacro(project))

	macro := readFile(t, filepath.Join(project, "custom", "continuo_full_refresh.sql"))
	assert.Contains(t, macro, "macro should_full_refresh()")
	assert.Contains(t, macro, "env_var('CONTINUO_FULL_REFRESH_RELATION', '')")
	assert.NoFileExists(t, filepath.Join(project, "target", "run_results.json"))
}

func TestAddFullRefreshMacro_KeepsAFileOfTheMacrosName(t *testing.T) {
	project := t.TempDir()
	writeFiles(t, project, map[string]string{"dbt_project.yml": "name: finance\n", "macros/continuo_full_refresh.sql": "-- the team's own\n"})

	require.NoError(t, addFullRefreshMacro(project))

	assert.Equal(t, "-- the team's own\n", readFile(t, filepath.Join(project, "macros", "continuo_full_refresh.sql")))
	assert.Contains(t, readFile(t, filepath.Join(project, "macros", "continuo_full_refresh_1.sql")), "macro should_full_refresh()")
}

func TestAddFullRefreshMacro_RefusesAProjectThatDefinesItsOwnShouldFullRefresh(t *testing.T) {
	project := t.TempDir()
	writeFiles(t, project, map[string]string{"dbt_project.yml": "macro-paths: [macros, shared]\n",
		"shared/full/mine.sql": "{%- macro should_full_refresh() -%}{{ return(false) }}{%- endmacro %}\n",
		"macros/a.sql":         "{% macro   should_full_refresh  ( ) %}{% endmacro %}\n",
		"macros/commented.sql": "{# {% macro should_full_refresh() %}{% endmacro %} #}\n",
		"macros/not_sql.txt":   "{% macro should_full_refresh() %}{% endmacro %}\n",
	})

	err := addFullRefreshMacro(project)
	var refused refusal
	require.True(t, errors.As(err, &refused), "%v", err)
	assert.Equal(t, macroConflict, refused.reason)
	assert.Equal(t, "the project already defines a macro named should_full_refresh (macros/a.sql, shared/full/mine.sql), "+
		"so continuo cannot add its full refresh macro; remove that macro, or set +full_refresh: true on the seed", refused.message)
	assert.NoFileExists(t, filepath.Join(project, "macros", "continuo_full_refresh.sql"))
}

// writeRunResults writes the run results dbt writes in project's target
// directory, and a manifest beside them when manifest is not nil.
func writeRunResults(t *testing.T, project string, results any, manifest any) {
	t.Helper()
	raw, err := json.Marshal(results)
	require.NoError(t, err)
	files := map[string]string{"target/run_results.json": string(raw)}
	if manifest != nil {
		m, err := json.Marshal(manifest)
		require.NoError(t, err)
		files["target/manifest.json"] = string(m)
	}
	writeFiles(t, project, files)
}

func seedResult(relationName, code string) map[string]any {
	return map[string]any{"unique_id": "seed.finance.seed_fx_rates_eur", "status": "success",
		"relation_name": relationName, "adapter_response": map[string]any{"_message": code + " 2", "code": code}}
}

func TestCheckTableCreated_PassesWhenDbtReportsCreateForTheSeed(t *testing.T) {
	project := t.TempDir()
	t.Setenv("DBT_TARGET_PATH", "")
	writeRunResults(t, project, map[string]any{"results": []any{seedResult(`"warehouse"."analytics"."seed_fx_rates_eur"`, "CREATE")}}, nil)
	require.NoError(t, checkTableCreated(project, "analytics.seed_fx_rates_eur"))
}

// dbt states no relation_name for a seed on some adapters: the relation is
// read from the manifest dbt wrote beside the run results.
func TestCheckTableCreated_ReadsTheRelationFromTheManifestWhenDbtStatesNone(t *testing.T) {
	project := t.TempDir()
	t.Setenv("DBT_TARGET_PATH", "")
	writeRunResults(t, project, map[string]any{"results": []any{seedResult("", "CREATE")}},
		map[string]any{"nodes": map[string]any{"seed.finance.seed_fx_rates_eur": map[string]any{"schema": "Analytics", "alias": "Seed_FX_Rates_EUR"}}})
	require.NoError(t, checkTableCreated(project, "analytics.seed_fx_rates_eur"))
}

func TestCheckTableCreated_ReadsTheRunResultsWhereDbtTargetPathSays(t *testing.T) {
	project := t.TempDir()
	target := filepath.Join(t.TempDir(), "target")
	t.Setenv("DBT_TARGET_PATH", target)
	raw, _ := json.Marshal(map[string]any{"results": []any{seedResult(`"w"."analytics"."seed_fx_rates_eur"`, "CREATE")}})
	require.NoError(t, os.MkdirAll(target, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(target, "run_results.json"), raw, 0o644))
	require.NoError(t, checkTableCreated(project, "analytics.seed_fx_rates_eur"))
}

func TestCheckTableCreated_RefusesWhatDoesNotShowTheTableWasCreated(t *testing.T) {
	for name, tc := range map[string]struct {
		runResults string
		prefix     string
	}{
		"kept the table":         {`{"results":[{"unique_id":"seed.finance.seed_fx_rates_eur","relation_name":"\"w\".\"analytics\".\"seed_fx_rates_eur\"","adapter_response":{"code":"INSERT"}}]}`, "dbt kept the table of analytics.seed_fx_rates_eur and only inserted its rows (INSERT)"},
		"no code":                {`{"results":[{"unique_id":"seed.finance.seed_fx_rates_eur","relation_name":"\"w\".\"analytics\".\"seed_fx_rates_eur\""}]}`, "dbt kept the table of analytics.seed_fx_rates_eur and only inserted its rows (no code)"},
		"no result for the seed": {`{"results":[{"unique_id":"model.finance.other","relation_name":"\"w\".\"analytics\".\"seed_fx_rates_eur\"","adapter_response":{"code":"CREATE"}}]}`, "dbt's run results hold no result for the seed analytics.seed_fx_rates_eur"},
		"not JSON":               {`{not json`, "dbt's run results cannot be read ("},
		"not an object":          {`[]`, "dbt's run results cannot be read ("},
		"results not a list":     {`{"results": {"seed": 1}}`, "dbt's run results cannot be read ("},
	} {
		project := t.TempDir()
		t.Setenv("DBT_TARGET_PATH", "")
		writeFiles(t, project, map[string]string{"target/run_results.json": tc.runResults})

		err := checkTableCreated(project, "analytics.seed_fx_rates_eur")
		var refused refusal
		require.True(t, errors.As(err, &refused), "%s: %v", name, err)
		assert.Equal(t, keptTable, refused.reason, name)
		assert.True(t, strings.HasPrefix(refused.message, tc.prefix), "%s: %s", name, refused.message)
	}

	project := t.TempDir()
	t.Setenv("DBT_TARGET_PATH", "")
	err := checkTableCreated(project, "analytics.seed_fx_rates_eur")
	var refused refusal
	require.True(t, errors.As(err, &refused))
	assert.True(t, strings.HasPrefix(refused.message, "dbt wrote no run_results.json in "+filepath.Join(project, "target")), refused.message)
}
