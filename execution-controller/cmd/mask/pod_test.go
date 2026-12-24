package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The test build reads the pod token and the container's counters at these
// paths from the folder the program runs in, so every test gives it a pod of
// its own (pod).
const (
	podTokenForTest = "pod-token/token" //nolint:gosec // G101: where the token's file lies, no credential
	cgroupForTest   = "cgroup"
)

// pod is what the main container of a task's Job holds for mask beside the
// team's image, in a folder of its own that the program and its command run in.
type pod struct {
	t   testing.TB
	dir string
	// tokens counts the pod tokens written.
	tokens int
}

func newPod(t testing.TB) *pod {
	t.Helper()
	return &pod{t: t, dir: t.TempDir()}
}

// writeToken writes token as the kubelet writes a projected volume: into a new
// timestamped folder, which the link ..data names from one moment to the next,
// and removes the folder it named before.
func (p *pod) writeToken(token string) {
	p.t.Helper()
	p.tokens++
	volume := filepath.Join(p.dir, filepath.Dir(podTokenForTest))
	stamped := fmt.Sprintf("..2026_12_24_10_00_00.%09d", p.tokens)
	require.NoError(p.t, os.MkdirAll(filepath.Join(volume, stamped), 0o750))
	require.NoError(p.t, os.WriteFile(filepath.Join(volume, stamped, filepath.Base(podTokenForTest)), []byte(token), 0o600))
	before, _ := os.Readlink(filepath.Join(volume, "..data"))
	require.NoError(p.t, os.Symlink(stamped, filepath.Join(volume, "..data_tmp")))
	require.NoError(p.t, os.Rename(filepath.Join(volume, "..data_tmp"), filepath.Join(volume, "..data")))
	if before == "" {
		require.NoError(p.t, os.Symlink(filepath.Join("..data", filepath.Base(podTokenForTest)), filepath.Join(p.dir, podTokenForTest)))
		return
	}
	require.NoError(p.t, os.RemoveAll(filepath.Join(volume, before)))
}

// writeCounters writes the files of a cgroup v2 into folder: the CPU time,
// the memory and the part of it that is inactive file cache. Each file changes
// from one moment to the next, as the kernel's do.
func (p *pod) writeCounters(folder string, cpu time.Duration, memory, inactiveFile int64) {
	p.t.Helper()
	require.NoError(p.t, os.MkdirAll(filepath.Join(p.dir, folder), 0o750))
	for name, text := range map[string]string{
		"cpu.stat":       fmt.Sprintf("usage_usec %d\nuser_usec 1\nsystem_usec 1\n", cpu.Microseconds()),
		"memory.current": fmt.Sprintf("%d\n", memory),
		"memory.stat":    fmt.Sprintf("anon 1\ninactive_anon 1\ninactive_file %d\nactive_file 1\n", inactiveFile),
	} {
		file := filepath.Join(p.dir, folder, name)
		require.NoError(p.t, os.WriteFile(file+".new", []byte(text), 0o600))
		require.NoError(p.t, os.Rename(file+".new", file))
	}
}

// touch creates the empty file name, which a command of the test waits for.
func (p *pod) touch(name string) {
	p.t.Helper()
	require.NoError(p.t, os.WriteFile(filepath.Join(p.dir, name), nil, 0o600))
}

// written is when the file name was written.
func (p *pod) written(name string) time.Time {
	p.t.Helper()
	file, err := os.Stat(filepath.Join(p.dir, name))
	require.NoError(p.t, err)
	return file.ModTime()
}

// running is mask running a command in the pod.
type running struct {
	pod            *pod
	cmd            *exec.Cmd
	stdout, stderr bytes.Buffer
	ended          chan error
}

// start starts mask around script, with env added to its environment.
func (p *pod) start(script string, env ...string) *running {
	p.t.Helper()
	return p.startCommand([]string{"sh", "-c", script}, env...)
}

// startCommand starts mask around command, with env added to its environment.
func (p *pod) startCommand(command []string, env ...string) *running {
	p.t.Helper()
	r := &running{pod: p, ended: make(chan error, 1)}
	r.cmd = exec.Command(maskBinary, append([]string{"--"}, command...)...) //nolint:gosec // G204: the program the test built, around the test's own command
	r.cmd.Dir = p.dir
	r.cmd.Env = append(os.Environ(), env...)
	r.cmd.Stdout, r.cmd.Stderr = &r.stdout, &r.stderr
	// A process group of its own, so that a test can signal all its processes.
	r.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(p.t, r.cmd.Start())
	// The command goes on when only mask is killed.
	p.t.Cleanup(func() { _ = syscall.Kill(-r.cmd.Process.Pid, syscall.SIGKILL) })
	go func() { r.ended <- r.cmd.Wait() }()
	return r
}

// waitForFile waits until the command of the test has written the file name.
func (r *running) waitForFile(name string) {
	r.pod.t.Helper()
	require.Eventually(r.pod.t, func() bool {
		_, err := os.Stat(filepath.Join(r.pod.dir, name))
		return err == nil
	}, 10*time.Second, 5*time.Millisecond, "the command never wrote %s", name)
}

// wait waits until mask ended and returns its exit status.
func (r *running) wait() int {
	r.pod.t.Helper()
	select {
	case <-r.ended:
		return r.cmd.ProcessState.ExitCode()
	case <-time.After(20 * time.Second):
		require.FailNow(r.pod.t, "mask did not end", "stdout %q, stderr %q", r.stdout.String(), r.stderr.String())
		return 0
	}
}

// untilFile is the shell command that waits until the test created name. It gives
// up after a minute or two, so it does not go on forever when the tests are
// killed.
func untilFile(name string) string {
	return "n=0; while [ ! -e " + name + " ] && [ $n -lt 3000 ]; do sleep 0.02; n=$((n+1)); done"
}

// lines are the lines of a text, without their line breaks.
func lines(text string) []string { return strings.Split(strings.TrimSuffix(text, "\n"), "\n") }
