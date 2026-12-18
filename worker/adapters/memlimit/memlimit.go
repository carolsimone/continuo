// Package memlimit gives the worker's Go runtime a soft memory limit below its
// container's memory limit, so Go frees memory before Kubernetes kills the
// container for it, rather than only once its heap has doubled since its last
// collection.
//
// At start the worker reads its container's memory limit from the cgroup
// (memory.max under cgroup v2, memory/memory.limit_in_bytes under cgroup v1)
// and sets Go's soft limit to 90% of it. A GOMEMLIMIT the operator sets wins,
// since Go applied it at start, and a container with no memory limit gets no
// soft limit.
package memlimit

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"runtime/debug"
	"strconv"
	"strings"
)

// Root is the folder of the container's own cgroup files.
const Root = "/sys/fs/cgroup"

// files are the cgroup files that name a container's memory limit, under
// Root, in the order they are read: cgroup v2's, then cgroup v1's.
var files = []string{"memory.max", "memory/memory.limit_in_bytes"}

// unlimited is the least value cgroup v1 names a container with no memory
// limit by: it writes a number near the largest one.
const unlimited = int64(1) << 62

// Decision is the soft memory limit the worker sets.
type Decision struct {
	// Container is the container's memory limit in bytes, as its cgroup
	// names it; 0 when it has none.
	Container int64
	// Limit is the soft limit the worker sets, in bytes: 90% of Container,
	// 0 when it sets none.
	Limit int64
	// Operator is the GOMEMLIMIT the operator set, which Go applied at start;
	// empty when unset.
	Operator string
}

// Decide reads the container's memory limit from fsys, the container's cgroup
// folder (Root), and returns the soft limit to set: 90% of it, none when the
// container has no limit, and none when operator, the GOMEMLIMIT the operator
// set, is not empty. A cgroup file that names no number is an error.
func Decide(fsys fs.FS, operator string) (Decision, error) {
	container, err := containerLimit(fsys)
	if err != nil {
		return Decision{}, err
	}
	d := Decision{Container: container, Operator: operator}
	if operator == "" {
		d.Limit = container/10*9 + container%10*9/10
	}
	return d, nil
}

// containerLimit is the memory limit the first cgroup file of files names,
// 0 when it names none or no such file exists.
func containerLimit(fsys fs.FS) (int64, error) {
	for _, name := range files {
		raw, err := fs.ReadFile(fsys, name)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read %s/%s: %w", Root, name, err)
		}
		value := strings.TrimSpace(string(raw))
		if value == "max" {
			return 0, nil
		}
		limit, err := strconv.ParseInt(value, 10, 64)
		if err != nil || limit <= 0 {
			return 0, fmt.Errorf("%s/%s names no memory limit: %q", Root, name, value)
		}
		if limit >= unlimited {
			return 0, nil
		}
		return limit, nil
	}
	return 0, nil
}

// Apply sets Go's soft memory limit as d says and logs the limit Go runs
// with.
func Apply(d Decision, logger *slog.Logger) {
	switch {
	case d.Operator != "":
		logger.Info("Go's soft memory limit is the operator's GOMEMLIMIT", "gomemlimit", d.Operator,
			"soft_limit_bytes", debug.SetMemoryLimit(-1), "container_limit_bytes", d.Container)
	case d.Limit > 0:
		debug.SetMemoryLimit(d.Limit)
		logger.Info("Go's soft memory limit is set to 90% of the container's memory limit", "soft_limit_bytes", d.Limit,
			"container_limit_bytes", d.Container)
	default:
		logger.Info("The container has no memory limit, so Go's soft memory limit stays unset")
	}
}
