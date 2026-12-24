// Package cgroup reads what a container used from the counters Linux keeps
// for it in its cgroup v2.
package cgroup

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Root is the folder in which a container finds its own cgroup v2.
const Root = "/sys/fs/cgroup"

// Usage is what all processes of a container used together.
type Usage struct {
	// CPUTime is the CPU time so far. One second on two cores is 2 seconds.
	CPUTime time.Duration
	// WorkingSet is the memory now, in bytes, less the file cache that was not
	// used lately. It is the number Kubernetes evicts by.
	WorkingSet int64
}

// Read reads the counters in the folder root. A counter that is missing or
// that is no number is an error, so a zero is always a measured one. A
// machine that uses cgroup v1 has none of the files.
func Read(root string) (Usage, error) {
	micros, err := entry(filepath.Join(root, "cpu.stat"), "usage_usec")
	if err != nil {
		return Usage{}, err
	}
	current := filepath.Join(root, "memory.current")
	raw, err := os.ReadFile(current) //nolint:gosec // G304: a counter's file of the container's own cgroup
	if err != nil {
		return Usage{}, err
	}
	memory, err := number(current, strings.TrimSpace(string(raw)))
	if err != nil {
		return Usage{}, err
	}
	inactive, err := entry(filepath.Join(root, "memory.stat"), "inactive_file")
	if err != nil {
		return Usage{}, err
	}
	// The two memory files are read one after the other, so the file cache can
	// be the larger number. The kubelet counts 0 then too.
	return Usage{CPUTime: time.Duration(micros) * time.Microsecond, WorkingSet: max(0, memory-inactive)}, nil
}

// entry is the number of the line `name number` of the file file.
func entry(file, name string) (int64, error) {
	raw, err := os.ReadFile(file) //nolint:gosec // G304: a counter's file of the container's own cgroup
	if err != nil {
		return 0, err
	}
	for line := range strings.Lines(string(raw)) {
		if value, ok := strings.CutPrefix(line, name+" "); ok {
			return number(file, strings.TrimSpace(value))
		}
	}
	return 0, fmt.Errorf("%s has no %s", file, name)
}

// number is the number text, which file holds.
func number(file, text string) (int64, error) {
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s holds no number: %w", file, err)
	}
	return n, nil
}
