package ports

import (
	"fmt"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// Settings is the worker's settings ConfigMap as the worker last read it. The
// worker watches the ConfigMap, so a change applies within seconds with no
// restart.
type Settings interface {
	// Current returns what the ConfigMap holds. All of it is of the same
	// version of the ConfigMap, so a reader that judges a Run by more than one
	// setting calls it once: two calls can straddle a change.
	Current() CurrentSettings
	// Changed receives a value after the ConfigMap changes; at most one waits, so
	// a reader that falls behind reads Current once for several changes.
	Changed() <-chan struct{}
}

// CurrentSettings is what one version of the settings ConfigMap holds.
type CurrentSettings struct {
	// PauseProblem is nil while the customer has not paused the worker (the key
	// paused), and a *PauseError otherwise: the customer paused it, or the worker
	// cannot tell whether they did.
	PauseProblem error
	// MaxJobSizes is the maximum Job size, the most memory and CPU a team may
	// ask for one of its nodes (the key maxJobSize). It is empty while
	// MaxJobSizeProblem, a *MaxJobSizeError, says why the worker cannot tell it.
	MaxJobSizes       pkgmodel.MaxJobSizes
	MaxJobSizeProblem error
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

// MaxJobSizeError says why the worker knows no maximum Job size: the ConfigMap is
// missing, or its key holds a value that is no maximum. Source names the key for
// a person, such as "the key maxJobSize of ConfigMap continuo-worker-settings".
// While it lasts the worker is not ready: it refuses every Run as not_ready,
// naming the problem, and its check results name the check max_job_size
// (model.WorkerCheckMaxJobSize).
type MaxJobSizeError struct {
	Source string
	Err    error
}

func (e *MaxJobSizeError) Error() string {
	return fmt.Sprintf("the worker cannot tell the maximum Job size (%s): %v", e.Source, e.Err)
}

func (e *MaxJobSizeError) Unwrap() error { return e.Err }
