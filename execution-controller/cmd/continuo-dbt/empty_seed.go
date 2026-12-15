package main

import (
	_ "embed"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/warehouse"
)

// emptySeedTemplate is the empty seed load for an engine whose seed
// materialization is dbt's own: a load_csv_rows macro for the engine that
// inserts no row (see the file's comment). __ENGINE__ stands for the engine.
//
//go:embed empty_seed.sql
var emptySeedTemplate string

const emptySeedMacroFileStem = "continuo_empty_seed"

// seedLoadRowsVar is the environment variable continuo-dbt gives the seed
// command of a release check's seed build (none: insert no row), which the
// empty seed load and the seed load macro read. continuo-dbt removes it from
// every other command, so a value the team's image sets never empties a load.
const seedLoadRowsVar = "CONTINUO_SEED_LOAD_ROWS"

// emptySeedByMacro reports how --empty-seed=engine has the seed command load
// no row: byMacro is true when continuo's own seed load macro does it in its
// no-rows mode, on an engine whose every seed load runs that macro
// (pkg/warehouse.SeedLoadMacro: trino), and false when the empty seed load's
// load_csv_rows macro does, under dbt's own seed materialization (postgres,
// duckdb). known is false for an engine pkg/warehouse does not support.
func emptySeedByMacro(engine string) (byMacro, known bool) {
	if !slices.Contains(warehouse.Engines(), engine) {
		return false, false
	}
	byMacro, err := warehouse.SeedLoadMacro(engine)
	return byMacro, err == nil
}

// emptySeedMacro is the empty seed load of engine, a supported engine whose
// seed materialization is dbt's own (emptySeedByMacro false).
func emptySeedMacro(engine string) string {
	return strings.ReplaceAll(emptySeedTemplate, "__ENGINE__", engine)
}
