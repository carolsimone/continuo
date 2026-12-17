package ports

import "fmt"

// Pause is the customer's pause switch, the key paused of the worker's
// settings ConfigMap, as the worker last read it. The worker watches the
// ConfigMap, so a change applies within seconds with no restart.
type Pause interface {
	// Paused returns nil while the customer has not paused the worker, and a
	// *PauseError otherwise: the customer paused it, or the worker cannot
	// tell whether they did.
	Paused() error
	// Changed receives a value after Paused changes; at most one waits, so a
	// reader that falls behind reads Paused once for several changes.
	Changed() <-chan struct{}
}

// PauseError says why the worker's pause switch keeps it from new Runs: the
// customer paused it (Err is nil), or the worker cannot tell whether they did
// (Err says why: the ConfigMap is missing, or its key holds no boolean).
// Source names the switch for a person, such as "the key paused of ConfigMap
// continuo-worker-settings". While it lasts the worker is not ready: it
// refuses every Run as not_ready, naming the problem, and its check results
// name the check pause (model.WorkerCheckPause).
type PauseError struct {
	Source string
	Err    error
}

func (e *PauseError) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("paused by the customer (%s is true)", e.Source)
	}
	return fmt.Sprintf("the worker cannot tell whether its customer paused it (%s): %v", e.Source, e.Err)
}

func (e *PauseError) Unwrap() error { return e.Err }
