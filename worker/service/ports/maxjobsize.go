package ports

import (
	"fmt"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// MaxJobSize is the maximum Job size, the most memory and CPU a team may ask for
// one of its nodes, as the worker last read it from the key maxJobSize of its
// settings ConfigMap. The worker watches the ConfigMap, so a change applies
// within seconds with no restart.
type MaxJobSize interface {
	// Current returns the maximum as last read, or a *MaxJobSizeError that says
	// why the worker knows none.
	Current() (pkgmodel.MaxJobSizes, error)
	// Changed receives a value after Current changes; at most one waits, so a
	// reader that falls behind reads Current once for several changes.
	Changed() <-chan struct{}
}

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
