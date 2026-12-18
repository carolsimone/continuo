package memlimit_test

import (
	"bytes"
	"log/slog"
	"runtime/debug"
	"testing"
	"testing/fstest"

	"github.com/carolsimone/continuo/worker/adapters/memlimit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cgroup is a container's cgroup folder (/sys/fs/cgroup) holding one file.
// The tests read the cgroup files from an fstest.MapFS laid out as cgroup v1
// and v2 lay them out: the real files of the machine that runs a test name
// that machine's own limit, which no test can set.
func cgroup(path, content string) fstest.MapFS {
	return fstest.MapFS{path: &fstest.MapFile{Data: []byte(content)}}
}

// Under cgroup v2 the container's limit is memory.max, and Go's soft limit is
// 90% of it.
func TestTheSoftLimitIsNinetyPercentOfCgroupV2sLimit(t *testing.T) {
	d, err := memlimit.Decide(cgroup("memory.max", "268435456\n"), "")
	require.NoError(t, err)
	assert.Equal(t, memlimit.Decision{Container: 268435456, Limit: 241591910}, d)
}

// Under cgroup v1 the container's limit is memory/memory.limit_in_bytes.
func TestTheSoftLimitIsNinetyPercentOfCgroupV1sLimit(t *testing.T) {
	d, err := memlimit.Decide(cgroup("memory/memory.limit_in_bytes", "1073741824\n"), "")
	require.NoError(t, err)
	assert.Equal(t, memlimit.Decision{Container: 1073741824, Limit: 966367641}, d)
}

// A GOMEMLIMIT the operator set wins: Go applied it at start, and the worker
// sets nothing.
func TestAnOperatorsGOMEMLIMITWins(t *testing.T) {
	d, err := memlimit.Decide(cgroup("memory.max", "268435456\n"), "200MiB")
	require.NoError(t, err)
	assert.Equal(t, memlimit.Decision{Container: 268435456, Operator: "200MiB"}, d)
}

// A container with no memory limit gets no soft limit: cgroup v2 says max,
// cgroup v1 a number near the largest one, and a process outside a cgroup
// has no file at all.
func TestAContainerWithNoLimitGetsNoSoftLimit(t *testing.T) {
	for name, fsys := range map[string]fstest.MapFS{
		"cgroup v2 max":  cgroup("memory.max", "max\n"),
		"cgroup v1 none": cgroup("memory/memory.limit_in_bytes", "9223372036854771712\n"),
		"no cgroup file": {},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := memlimit.Decide(fsys, "")
			require.NoError(t, err)
			assert.Equal(t, memlimit.Decision{}, d)
		})
	}
}

// A file that names no number is an error, which names the file.
func TestAnUnreadableLimitIsAnError(t *testing.T) {
	_, err := memlimit.Decide(cgroup("memory.max", "lots\n"), "")
	assert.ErrorContains(t, err, "memory.max")
}

// Apply sets Go's soft memory limit to the decided limit and logs it; with
// the operator's GOMEMLIMIT, or no limit, it leaves the limit Go runs with
// and logs that.
func TestApplySetsTheDecidedLimitAndLogsIt(t *testing.T) {
	before := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })
	var logged bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logged, nil))

	memlimit.Apply(memlimit.Decision{Container: 268435456, Limit: 241591910}, logger)
	assert.Equal(t, int64(241591910), debug.SetMemoryLimit(-1))
	assert.Contains(t, logged.String(), `"soft_limit_bytes":241591910`)

	logged.Reset()
	memlimit.Apply(memlimit.Decision{Container: 268435456, Operator: "200MiB"}, logger)
	assert.Equal(t, int64(241591910), debug.SetMemoryLimit(-1), "the limit Go runs with stays")
	assert.Contains(t, logged.String(), `"gomemlimit":"200MiB"`)

	logged.Reset()
	memlimit.Apply(memlimit.Decision{}, logger)
	assert.Equal(t, int64(241591910), debug.SetMemoryLimit(-1))
	assert.Contains(t, logged.String(), "no memory limit")
}
