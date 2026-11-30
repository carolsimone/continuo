package model

import (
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

// fullRefreshReason returns the reason a termination message names, and ok
// false for a message that names none of fullRefreshReasons. The Job
// observation reads it from any failed main container; a Deployment keeps it
// only when its dispatch overrides the seed's full refresh setting.
func fullRefreshReason(msg string) (pkgmodel.FailureReason, bool) {
	for _, r := range fullRefreshReasons {
		if strings.HasPrefix(msg, string(r)+": ") {
			return r, true
		}
	}
	return "", false
}

// isFullRefreshReason reports whether r is one of fullRefreshReasons.
func isFullRefreshReason(r pkgmodel.FailureReason) bool {
	for _, known := range fullRefreshReasons {
		if r == known {
			return true
		}
	}
	return false
}
