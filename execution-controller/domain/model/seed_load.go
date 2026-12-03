package model

import (
	"slices"
	"strings"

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

// seedLoadMacroReason returns the reason a termination message names, and ok
// false for a message that names none of seedLoadMacroReasons. The Job
// observation reads it from any failed main container; a Deployment keeps it
// only when its task is marked for the seed load macro (Deployment.Observe).
func seedLoadMacroReason(msg string) (pkgmodel.FailureReason, bool) {
	for _, r := range seedLoadMacroReasons {
		if strings.HasPrefix(msg, string(r)+": ") {
			return r, true
		}
	}
	return "", false
}

// isSeedLoadMacroReason reports whether r is one of seedLoadMacroReasons.
func isSeedLoadMacroReason(r pkgmodel.FailureReason) bool {
	return slices.Contains(seedLoadMacroReasons, r)
}
