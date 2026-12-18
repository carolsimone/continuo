package memlimit_test

import (
	"testing"
	"testing/fstest"

	"github.com/carolsimone/continuo/worker/adapters/memlimit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cgroup is a container's cgroup folder (/sys/fs/cgroup) holding one file.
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
