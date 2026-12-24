package cgroup_test

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/cgroup"
)

// ownCgroup is the folder of the cgroup v2 this test process runs in: Root
// itself in a container, and a folder under it on a machine.
func ownCgroup(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("/proc/self/cgroup")
	require.NoError(t, err)
	for line := range strings.Lines(string(raw)) {
		if path, ok := strings.CutPrefix(strings.TrimSpace(line), "0::"); ok {
			return filepath.Join(cgroup.Root, path)
		}
	}
	require.FailNow(t, "this test needs a machine that uses cgroup v2", "/proc/self/cgroup holds %q", raw)
	return ""
}

// ownCPUTime is the CPU time this process used.
func ownCPUTime(t *testing.T) time.Duration {
	t.Helper()
	var used syscall.Rusage
	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &used))
	return time.Duration(used.Utime.Nano() + used.Stime.Nano())
}

// Against the real kernel: the counters of a cgroup hold at least what this
// process uses in it. Other processes can share the cgroup, such as other
// packages' tests, so they can hold more, but no more CPU time than all cores
// gave in that time.
func TestReadReadsTheKernelsCounters(t *testing.T) {
	const memory, work = 64 << 20, 200 * time.Millisecond
	root := ownCgroup(t)
	started, own := time.Now(), ownCPUTime(t)
	before, err := cgroup.Read(root)
	require.NoError(t, err)

	held := bytes.Repeat([]byte("x"), memory)
	for ownCPUTime(t)-own < work {
		_ = bytes.Count(held, []byte("y"))
	}
	after, err := cgroup.Read(root)
	require.NoError(t, err)
	elapsed := time.Since(started)
	runtime.KeepAlive(held)

	assert.GreaterOrEqual(t, after.WorkingSet, int64(memory))
	used := after.CPUTime - before.CPUTime
	// The kernel counts a process's own time in steps of up to 10 ms.
	assert.Greater(t, used, work/2)
	assert.LessOrEqual(t, used, 2*elapsed*time.Duration(runtime.NumCPU()))
}
