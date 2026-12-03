package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// seedLoadMacroReasons are the failure reasons continuo-dbt names on the
// termination message, as "<reason>: <message>", for a task whose team
// container loads a seed with the seed load macro (a seed task on Trino): it
// stopped before dbt (the project defines its own seed materialization for the
// trino adapter, or a macro the seed load macro defines), or it found after
// dbt that the catalog cannot replace a table, that a seed loaded without the
// macro, or that a load dbt finished left no run results to tell.
var seedLoadMacroReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedLoadMacroConflict,
	pkgmodel.FailureReasonSeedTableReplaceUnsupported,
	pkgmodel.FailureReasonSeedLoadMacroUnused,
}

// loadRefusedReasons are the failure reasons continuo-dbt names for a task it
// adds either macro to (the seed load macro, or the full refresh macro of an
// override): a check before dbt found that dbt would not load the copy that
// holds the macros, or the seed load macro refused the load before it changed
// the table.
var loadRefusedReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedLoadRefused,
}
