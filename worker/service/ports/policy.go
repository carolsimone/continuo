package ports

import (
	"fmt"

	"github.com/carolsimone/continuo/worker/domain/policy"
)

// Policy is the customer's policy file as the worker last read it from its
// ConfigMap, which the worker watches by name, so a change applies within
// seconds with no restart.
type Policy interface {
	// Current returns the file as last read, or a *PolicyError that says why
	// the worker has none: the ConfigMap is missing, or the file it holds
	// cannot be read.
	Current() (policy.File, error)
	// Changed receives a value after Current changes; at most one waits, so
	// a reader that falls behind reads Current once for several changes.
	Changed() <-chan struct{}
}

// PolicyError says why the worker has no policy file: the ConfigMap is
// missing (Err is nil), or its key Key holds no file that reads (Err says
// why). While it lasts the worker is not ready: it refuses every Run as
// not_ready, naming the problem, and its check results name the check
// PolicyCheck.
type PolicyError struct {
	ConfigMap string
	Key       string
	Err       error
}

// PolicyCheck is the name of the check of the policy file in the worker's
// check results and on its /ready endpoint.
const PolicyCheck = "policy_file"

func (e *PolicyError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("the policy file (ConfigMap %s, key %s) is missing", e.ConfigMap, e.Key)
	}
	return fmt.Sprintf("the policy file (ConfigMap %s, key %s) cannot be read: %v", e.ConfigMap, e.Key, e.Err)
}

func (e *PolicyError) Unwrap() error { return e.Err }
