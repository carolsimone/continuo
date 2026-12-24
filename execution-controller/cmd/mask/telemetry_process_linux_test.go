package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// The tests of this file look at mask's processes through /proc.

// The telemetry process is one of its own: when it dies, the node runs on and
// nothing waits for it.
func TestAKilledTelemetryProcessLeavesTheNodeRunning(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start("echo before; "+untilFile("killed")+"; echo after; exit 3", port.env())
	port.waitFor(1, nodetelemetry.PortTracesPath)
	require.NoError(t, syscall.Kill(r.telemetryProcess(), syscall.SIGKILL))
	p.touch("killed")
	touched := time.Now()

	assert.Equal(t, 3, r.wait())
	assert.Less(t, time.Since(touched), 1500*time.Millisecond)
	assert.Equal(t, "before\nafter\n", r.stdout.String())
	printed := lines(r.stderr.String())
	require.Len(t, printed, 1)
	assert.Contains(t, printed[0], "the telemetry process ended early: signal: killed")
}

// A telemetry process that hangs holds mask for the same 2 seconds.
func TestAHangingTelemetryProcessHoldsMaskForTwoSeconds(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("stopped")+"; exit 3", port.env())
	port.waitFor(1, nodetelemetry.PortTracesPath)
	require.NoError(t, syscall.Kill(r.telemetryProcess(), syscall.SIGSTOP))
	p.touch("stopped")
	touched := time.Now()

	assert.Equal(t, 3, r.wait())
	assert.Greater(t, time.Since(touched), 1900*time.Millisecond)
	assert.Less(t, time.Since(touched), 3*time.Second)
	assert.Contains(t, r.stderr.String(), "the telemetry process ended early: signal: killed")
}

// Without the address of the telemetry port mask starts no second process.
func TestMaskStartsNoTelemetryProcessUnlessAsked(t *testing.T) {
	t.Parallel()
	p := newPod(t)
	p.writeToken(podToken("one"))

	r := p.start("touch running; " + untilFile("looked"))
	r.waitForFile("running")
	children := r.children()
	p.touch("looked")

	assert.Equal(t, 0, r.wait())
	require.Len(t, children, 1)
	assert.Contains(t, children, "sh")
}

// The environment of the container is the node's: its secrets, and settings
// such as a proxy. The telemetry process gets none of it.
func TestTheTelemetryProcessGetsNoEnvironment(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("looked"), port.env(), "POSTGRES_PASSWORD="+secret)
	port.waitFor(1, nodetelemetry.PortTracesPath)
	environment, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(r.telemetryProcess()), "environ"))
	p.touch("looked")

	assert.Equal(t, 0, r.wait())
	require.NoError(t, err)
	assert.Empty(t, environment)
}

// A command whose output mask could not write whole has not succeeded, though
// it says so: its result can be in the part that is lost.
func TestACommandWhoseOutputIsLostHasFailed(t *testing.T) {
	full, err := os.OpenFile("/dev/full", os.O_WRONLY, 0)
	require.NoError(t, err)
	defer func() { _ = full.Close() }()
	for name, c := range map[string]struct {
		script string
		status int
	}{
		"it succeeded": {"echo result", 1},
		"it failed":    {"echo result; exit 3", 3},
	} {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(maskBinary, "--", "sh", "-c", c.script) //nolint:gosec // G204: the program the test built, around the test's own command
			var stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = full, &stderr
			err := cmd.Run()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			assert.Equal(t, c.status, exit.ExitCode())
			assert.Contains(t, stderr.String(), "no space left on device")
		})
	}
}

// telemetryProcess is the process id of the telemetry process mask started.
func (r *running) telemetryProcess() int {
	r.pod.t.Helper()
	children := r.children()
	require.Contains(r.pod.t, children, "mask")
	return children["mask"]
}

// children are the processes mask started, by the names of their programs.
func (r *running) children() map[string]int {
	r.pod.t.Helper()
	files, err := filepath.Glob("/proc/[0-9]*/stat")
	require.NoError(r.pod.t, err)
	children := map[string]int{}
	for _, file := range files {
		raw, err := os.ReadFile(file) //nolint:gosec // G304: a file of /proc
		if err != nil {
			continue // The process ended meanwhile.
		}
		// pid (name) state parent ...
		before, after, ok := strings.Cut(string(raw), " (")
		end := strings.LastIndex(after, ") ")
		require.True(r.pod.t, ok && end >= 0, "%s holds %q", file, raw)
		if strings.Fields(after[end+2:])[1] == strconv.Itoa(r.cmd.Process.Pid) {
			pid, err := strconv.Atoi(before)
			require.NoError(r.pod.t, err)
			children[after[:end]] = pid
		}
	}
	return children
}
