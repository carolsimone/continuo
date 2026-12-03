package model

import (
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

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
