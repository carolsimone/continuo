package model

import (
	"slices"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// fullRefreshReasons are the failure reasons the team container of a seed's
// load that overrides the seed's full refresh setting names on its
// termination message, as "<reason>: <message>": its prepare step stopped
// before dbt (the project defines its own should_full_refresh), or its verify
// step found that dbt kept the table.
var fullRefreshReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedFullRefreshMacroConflict,
	pkgmodel.FailureReasonSeedFullRefreshKeptTable,
}

// seedLoadMacroReasons are the failure reasons the team container of a task
// whose pod gets the seed load macro names on its termination message: its
// prepare step stopped before dbt (the project defines its own seed
// materialization for the trino adapter), its explain step found that the
// load failed because the catalog's connector cannot replace a table, or its
// verify or explain step found a seed loaded without the macro.
var seedLoadMacroReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedLoadMacroConflict,
	pkgmodel.FailureReasonSeedTableReplaceUnsupported,
	pkgmodel.FailureReasonSeedLoadMacroUnused,
}

// seedLoadRefusedReasons are the failure reasons the steps around a seed's
// load name with either macro: they stopped the load before it changed the
// table (seed_load_refused).
var seedLoadRefusedReasons = []pkgmodel.FailureReason{
	pkgmodel.FailureReasonSeedLoadRefused,
}

// seedLoadStepReason returns the reason a termination message names, and ok
// false for a message that names none of fullRefreshReasons,
// seedLoadMacroReasons and seedLoadRefusedReasons. The Job observation reads
// it from any failed main container; a Deployment keeps it only when its dispatch ran the step that
// names it (Deployment.Observe).
func seedLoadStepReason(msg string) (pkgmodel.FailureReason, bool) {
	for _, r := range slices.Concat(fullRefreshReasons, seedLoadMacroReasons, seedLoadRefusedReasons) {
		if strings.HasPrefix(msg, string(r)+": ") {
			return r, true
		}
	}
	return "", false
}
