package model

import (
	"strings"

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

// namedReason returns the reason of lists a termination message names, as
// "<reason>: <message>", and ok false for a message that names none of them.
// The Job observation reads it from any failed main container; a Deployment
// keeps it only when its attempt runs the step that names it
// (Deployment.Observe).
func namedReason(msg string, lists ...[]pkgmodel.FailureReason) (pkgmodel.FailureReason, bool) {
	for _, reasons := range lists {
		for _, r := range reasons {
			if strings.HasPrefix(msg, string(r)+": ") {
				return r, true
			}
		}
	}
	return "", false
}
