package ports

import (
	"fmt"

	"github.com/carolsimone/continuo/worker/domain/policy"
)

// Policy is the customer's policy file as the worker last read it, which the
// worker watches, so a change applies within seconds with no restart.
type Policy interface {
	// Current returns the file as last read, or a *PolicyError that says why
	// the worker has none: the file is missing, or cannot be read.
	Current() (policy.File, error)
	// Changed receives a value after Current changes; at most one waits, so
	// a reader that falls behind reads Current once for several changes.
	Changed() <-chan struct{}
}

// PolicyError says why the worker has no policy file: the file is missing
// (Err is nil), or it cannot be read (Err says why). Source says where the
// worker reads the file from, for a person, such as "ConfigMap
// continuo-worker-policy, key policy.yaml". While it lasts the worker is not
// ready: it refuses every Run as not_ready, naming the problem, and its check
// results name the check PolicyCheck.
type PolicyError struct {
	Source string
	Err    error
}

// PolicyCheck is the name of the check of the policy file in the worker's
// check results and on its /ready endpoint.
const PolicyCheck = "policy_file"

func (e *PolicyError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("the policy file (%s) is missing", e.Source)
	}
	return fmt.Sprintf("the policy file (%s) cannot be read: %v", e.Source, e.Err)
}

func (e *PolicyError) Unwrap() error { return e.Err }
