package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// seedLoadMacroReasons are the failure reasons continuo-dbt names on the
// termination message, as "<reason>: <message>", for a task whose team
// container loads a seed with the seed load macro (a seed task on Trino): it
// stopped before dbt (the project defines its own seed materialization for the
// trino adapter, or the load cannot reach dbt with the macro), or it found
// after dbt that the catalog cannot replace a table, that a seed loaded
// without the macro, or that the macro refused the load.
var seedLoadMacroReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedLoadMacroConflict,
	pkgmodel.FailureReasonSeedTableReplaceUnsupported,
	pkgmodel.FailureReasonSeedLoadMacroUnused,
	pkgmodel.FailureReasonSeedLoadRefused,
}
