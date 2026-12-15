package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/warehouse"
)

func TestParseArgs_ReadsTheEmptySeedOfEachSupportedEngine(t *testing.T) {
	for _, engine := range warehouse.Engines() {
		o, err := parseArgs([]string{"--workdir=/work", "--empty-seed=" + engine, "--project-dir=dbt", "--", "dbt", "seed"})
		require.NoError(t, err, engine)
		assert.Equal(t, engine, o.emptySeed)
		assert.Equal(t, "dbt", o.projectDir)
	}
	_, err := parseArgs([]string{"--workdir=/work", "--empty-seed=snowflake", "--", "dbt", "seed"})
	var usage usageError
	require.ErrorAs(t, err, &usage)
	assert.Contains(t, usage.detail, "--empty-seed names an engine this continuo-dbt has no empty seed load for: snowflake")
}

// Every engine continuo supports loads a release check's seed with no rows,
// so the seed-build leg's recipe can always ask for it, and an engine whose
// empty seed load is the seed load macro's no-rows mode is the one engine the
// seed load macro is written for.
func TestEmptySeedLoad_CoversEverySupportedEngine(t *testing.T) {
	for _, engine := range warehouse.Engines() {
		byMacro, known := emptySeedByMacro(engine)
		assert.True(t, known, engine)
		if byMacro {
			assert.Equal(t, seedLoadEngine, engine)
		}
	}
	_, known := emptySeedByMacro("")
	assert.False(t, known, "no engine named is no empty seed load")
}

func TestRun_TheEmptySeedLoadAddsTheEnginesMacroAndSwitchesItOnForTheCommandAlone(t *testing.T) {
	for _, engine := range []string{"postgres", "duckdb"} {
		t.Run(engine, func(t *testing.T) {
			b := newBox(t)
			writeFiles(t, b.project, map[string]string{"seeds/seed_fx_rates_eur.csv": "id\n1\n"})

			code, msg, out := b.run(t, []string{"--empty-seed=" + engine}, seedCommand)

			require.Equal(t, 0, code, out)
			assert.Empty(t, msg)
			assert.Equal(t, "none", strings.TrimSpace(readFile(t, filepath.Join(b.out, "seed_rows"))))
			macros := readFile(t, filepath.Join(b.copyOf(), "macros", "continuo_empty_seed.sql"))
			assert.Contains(t, macros, "{% macro "+engine+"__load_csv_rows(model, agate_table) %}")
			assert.Contains(t, macros, "env_var('CONTINUO_SEED_LOAD_ROWS', '')")
			_, err := os.Stat(filepath.Join(b.project, "macros"))
			assert.True(t, os.IsNotExist(err), "the image's own project is left untouched")
		})
	}
}

func TestRun_WithoutTheEmptySeedLoadTheCommandNeverSeesTheSwitch(t *testing.T) {
	b := newBox(t)

	code, _, out := b.run(t, nil, seedCommand, "CONTINUO_SEED_LOAD_ROWS=none")

	require.Equal(t, 0, code, out)
	assert.Equal(t, "unset", strings.TrimSpace(readFile(t, filepath.Join(b.out, "seed_rows"))),
		"a value the team's image sets must not empty a production load")
}

func TestRun_TheEmptySeedLoadOnTrinoRunsTheSeedLoadMacroInItsNoRowsMode(t *testing.T) {
	b := newBox(t)
	results := `{"results": [{"unique_id": "seed.finance.fx", "status": "success", "adapter_response": {"_message": "CREATE 0 (continuo seed load)"}}]}`

	code, msg, out := b.run(t, []string{"--empty-seed=trino"}, seedCommand,
		`FAKE_SCRIPT=mkdir -p "$DBT_TARGET_PATH" && echo '`+results+`' > "$DBT_TARGET_PATH/run_results.json"`,
		"DBT_TARGET_PATH="+filepath.Join(b.copyOf(), "target"))

	require.Equal(t, 0, code, out+msg)
	assert.Equal(t, "none", strings.TrimSpace(readFile(t, filepath.Join(b.out, "seed_rows"))))
	macros := readFile(t, filepath.Join(b.copyOf(), "macros", "continuo_seed_load.sql"))
	assert.Contains(t, macros, "{% materialization seed, adapter='trino' %}")
	assert.Contains(t, macros, "env_var('CONTINUO_SEED_LOAD_ROWS', '')")
}

func TestRun_AProjectThatDefinesTheEnginesLoadCsvRowsIsRefusedBeforeDbtRuns(t *testing.T) {
	b := newBox(t)
	writeFiles(t, b.project, map[string]string{
		"macros/fast_seed.sql": "{% macro postgres__load_csv_rows(model, agate_table) %}copy{% endmacro %}\n",
	})

	code, msg, out := b.run(t, []string{"--empty-seed=postgres"}, seedCommand)

	assert.Equal(t, refusedExit, code, out)
	assert.True(t, strings.HasPrefix(msg, string(pkgmodel.FailureReasonSeedLoadMacroConflict)+": "), msg)
	assert.Contains(t, msg, "a macro named postgres__load_csv_rows (macros/fast_seed.sql)")
	_, err := os.Stat(filepath.Join(b.out, "args"))
	assert.True(t, os.IsNotExist(err), "dbt never ran")
}
