package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// fullRefreshReasons are the failure reasons continuo-dbt, the team container's
// command of a seed's load that overrides the seed's full refresh setting,
// names on its termination message, as "<reason>: <message>": it stopped before
// dbt (the project defines its own should_full_refresh), or found that dbt kept
// the table.
var fullRefreshReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedFullRefreshMacroConflict,
	pkgmodel.FailureReasonSeedFullRefreshKeptTable,
}
