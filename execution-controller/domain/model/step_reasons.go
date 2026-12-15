package model

import (
	"slices"
	"strings"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// namedReason returns the reason of lists a termination message names, as
// "<reason>: <message>", and ok false for a message that names none of them.
// ExitRecord.Facts reads it from a failed main container, and the reasons of
// compiledCodeReasons from the first init container that failed; a
// Deployment keeps it only when its attempt runs the step that names it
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

// NamedByContainer reports whether reason is one a container of the pod names
// on its termination message (fullRefreshReasons, seedLoadMacroReasons,
// loadRefusedReasons, compiledCodeReasons), rather than one
// execution-controller decides from the rest of the record.
func NamedByContainer(reason pkgmodel.FailureReason) bool {
	for _, reasons := range [][]pkgmodel.FailureReason{fullRefreshReasons, seedLoadMacroReasons, loadRefusedReasons, compiledCodeReasons} {
		if slices.Contains(reasons, reason) {
			return true
		}
	}
	return false
}
