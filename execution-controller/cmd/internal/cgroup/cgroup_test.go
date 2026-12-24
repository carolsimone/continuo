package cgroup_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/cgroup"
)

// counters are the files of a container's cgroup v2 as Linux 6.8 writes them,
// cut after the lines that matter here.
func counters() map[string]string {
	return map[string]string{
		"cpu.stat":       "usage_usec 1509190\nuser_usec 1206892\nsystem_usec 302298\ncore_sched.force_idle_usec 0\nnr_periods 0\n",
		"memory.current": "734003200\n",
		"memory.stat":    "anon 524288000\nfile 188743680\ninactive_anon 0\nactive_anon 524288000\ninactive_file 104857600\nactive_file 83886080\nunevictable 0\n",
	}
}

// folder writes files into a new folder and returns it.
func folder(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600))
	}
	return dir
}

// The CPU time is usage_usec. The working set is memory.current less
// inactive_file, as the kubelet counts it.
func TestReadGivesTheCPUTimeAndTheWorkingSet(t *testing.T) {
	usage, err := cgroup.Read(folder(t, counters()))

	require.NoError(t, err)
	assert.Equal(t, cgroup.Usage{CPUTime: 1509190 * time.Microsecond, WorkingSet: 734003200 - 104857600}, usage)
}

// The kernel changes the two memory files between the reads, so the inactive
// file cache can be the larger number. The kubelet counts 0 then.
func TestAWorkingSetIsNeverBelowZero(t *testing.T) {
	files := counters()
	files["memory.current"] = "104857599\n"

	usage, err := cgroup.Read(folder(t, files))

	require.NoError(t, err)
	assert.Zero(t, usage.WorkingSet)
}

// Counters that are missing or that cannot be read are an error, never a zero.
// On cgroup v1 none of the three files is there.
func TestReadReportsCountersThatAreMissingOrCannotBeRead(t *testing.T) {
	for name, change := range map[string]func(files map[string]string){
		"cgroup v1":                 func(files map[string]string) { clear(files) },
		"no cpu.stat":               func(files map[string]string) { delete(files, "cpu.stat") },
		"no memory.current":         func(files map[string]string) { delete(files, "memory.current") },
		"no memory.stat":            func(files map[string]string) { delete(files, "memory.stat") },
		"no usage_usec":             func(files map[string]string) { files["cpu.stat"] = "user_usec 1206892\n" },
		"no inactive_file":          func(files map[string]string) { files["memory.stat"] = "active_file 83886080\n" },
		"a CPU time of no number":   func(files map[string]string) { files["cpu.stat"] = "usage_usec soon\n" },
		"a memory of no number":     func(files map[string]string) { files["memory.current"] = "max\n" },
		"an empty memory.current":   func(files map[string]string) { files["memory.current"] = "" },
		"a file cache of no number": func(files map[string]string) { files["memory.stat"] = "inactive_file -\n" },
	} {
		t.Run(name, func(t *testing.T) {
			files := counters()
			change(files)
			usage, err := cgroup.Read(folder(t, files))
			assert.Error(t, err)
			assert.Zero(t, usage)
		})
	}
}
