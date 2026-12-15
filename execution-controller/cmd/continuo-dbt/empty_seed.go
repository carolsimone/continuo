package main

import (
	_ "embed"
	"strings"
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

// emptySeedEngines maps each engine --empty-seed knows to how the seed
// command loads no row: true when continuo's own seed load macro does it in
// its no-rows mode (trino), false when the empty seed load's load_csv_rows
// macro does, under dbt's own seed materialization (postgres, duckdb).
var emptySeedEngines = map[string]bool{
	"postgres":     false,
	"duckdb":       false,
	seedLoadEngine: true,
}

// emptySeedMacro is the empty seed load of engine, an engine of
// emptySeedEngines whose value is false.
func emptySeedMacro(engine string) string {
	return strings.ReplaceAll(emptySeedTemplate, "__ENGINE__", engine)
}
