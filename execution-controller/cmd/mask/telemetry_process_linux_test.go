package main

import (
	"bytes"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// The tests of this file look at mask's processes through /proc.

// deaths are the ways in which a telemetry process dies here, each with the
// signal for it and what mask then says.
var deaths = map[string]struct {
	signal syscall.Signal
	reason string
}{
	"killed": {syscall.SIGKILL, "the telemetry process ended early: signal: killed"},
	// A Go program prints this signal and its stack, as it does a panic.
	"crashed": {syscall.SIGABRT, "SIGABRT: abort"},
}

// The telemetry process is one of its own: when it dies, the node runs on and
// nothing waits for it. mask says why it died, as far as it knows.
func TestATelemetryProcessThatDiesLeavesTheNodeRunning(t *testing.T) {
	t.Parallel()
	for name, c := range deaths {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, port := newPod(t), newTelemetryPort(t)
			p.writeToken(podToken("one"))

			r := p.start("echo before; "+untilFile("dead")+"; echo after; exit 3", port.env())
			port.waitFor(1, nodetelemetry.PortTracesPath)
			r.kill(r.telemetryProcess(), c.signal, hasEnded)
			p.touch("dead")
			touched := time.Now()

			assert.Equal(t, 3, r.wait())
			assert.Less(t, time.Since(touched), 2*time.Second)
			assert.Equal(t, "before\nafter\n", r.stdout.String())
			printed := lines(r.stderr.String())
			require.Len(t, printed, 1)
			assert.Contains(t, printed[0], c.reason)
		})
	}
}

// A telemetry process can also die while it makes the last send again. Then its
// death is the reason, and not what the worker answered before.
func TestATelemetryProcessThatDiesDuringTheLastSendIsTheReason(t *testing.T) {
	t.Parallel()
	for name, c := range deaths {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, port := newPod(t), newTelemetryPort(t, func(port *telemetryPort) { port.status = func(*sent) int { return 500 } })
			p.writeToken(podToken("one"))

			r := p.start(untilFile("ended")+"; exit 3", port.env())
			port.waitFor(1, nodetelemetry.PortTracesPath)
			process := r.telemetryProcess()
			p.touch("ended")
			require.Eventually(t, func() bool { return len(port.lastSends()) > 1 }, 10*time.Second, 5*time.Millisecond)
			require.NoError(t, syscall.Kill(process, c.signal))

			assert.Equal(t, 3, r.wait())
			assert.Contains(t, r.stderr.String(), c.reason)
		})
	}
}

// A process the command left behind can hold the output for all of the 2
// seconds. mask then asks what ended the telemetry process only after them, and
// still names what ended it before. The two moments can lie microseconds apart,
// so 20 pods end at once.
func TestAKilledTelemetryProcessIsNotCalledLate(t *testing.T) {
	t.Parallel()
	var pods []*running
	for range 20 {
		p, port := newPod(t), newTelemetryPort(t)
		p.writeToken(podToken("one"))
		pods = append(pods, p.start("sleep 30 & "+untilFile("killed")+"; exit 3", port.env()))
		port.waitFor(1, nodetelemetry.PortTracesPath)
	}
	for _, r := range pods {
		require.NoError(t, syscall.Kill(r.telemetryProcess(), syscall.SIGKILL))
	}
	touched := time.Now()
	for _, r := range pods {
		r.pod.touch("killed")
	}

	for _, r := range pods {
		assert.Equal(t, 3, r.wait())
		assert.Contains(t, r.stderr.String(), "the telemetry process ended early: signal: killed")
	}
	assert.Greater(t, time.Since(touched), 1900*time.Millisecond)
}

// A telemetry process that hangs holds mask for the same 2 seconds.
func TestAHangingTelemetryProcessHoldsMaskForTwoSeconds(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("stopped")+"; exit 3", port.env())
	port.waitFor(1, nodetelemetry.PortTracesPath)
	r.kill(r.telemetryProcess(), syscall.SIGSTOP, hasStopped)
	p.touch("stopped")
	touched := time.Now()

	assert.Equal(t, 3, r.wait())
	assert.Greater(t, time.Since(touched), 1900*time.Millisecond)
	assert.Less(t, time.Since(touched), 3*time.Second)
	assert.Contains(t, r.stderr.String(), "the telemetry process did not end in time")
}

// When mask itself is killed, its telemetry process does not stay behind.
func TestTheTelemetryProcessEndsWithMask(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		script string
		last   bool
	}{
		"while the command runs":          {script: "sleep 5"},
		"while the last send is repeated": {script: untilFile("ended") + "; exit 3", last: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, port := newPod(t), newTelemetryPort(t, func(port *telemetryPort) { port.status = func(*sent) int { return 500 } })
			p.writeToken(podToken("one"))

			r := p.start(c.script, port.env())
			port.waitFor(1, nodetelemetry.PortTracesPath)
			process := r.telemetryProcess()
			if c.last {
				p.touch("ended")
				port.first(func(s *sent) bool { return s.isLast(t) })
			}
			require.NoError(t, r.cmd.Process.Kill())
			r.wait()

			assert.Eventually(t, func() bool { return hasEnded(process) }, 5*time.Second, 10*time.Millisecond)
		})
	}
}

// A network policy can drop every packet to the worker. The process then gives
// each connection up soon after its request, so they do not pile up while a
// long attempt runs.
func TestTheTelemetryProcessKeepsNoConnectionItGaveUp(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newClosedPort(t)
	p.writeToken(podToken("one"))
	p.writeCounters(cgroupForTest, time.Second, 2*mib, mib)
	port.dropPackets()

	r := p.start("touch running; "+untilFile("looked"), recipe.TelemetryURLEnv+"="+port.url)
	r.waitForFile("running")
	most := 0
	for range 35 {
		most = max(most, r.connections())
		time.Sleep(100 * time.Millisecond)
	}
	p.touch("looked")

	assert.Equal(t, 0, r.wait())
	assert.Positive(t, most)
	assert.LessOrEqual(t, most, 3)
	assert.Contains(t, r.stderr.String(), "no answer in time")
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

// kill sends signal to the process pid and returns once done says that it has
// worked. On a busy machine the process can run on for a moment.
func (r *running) kill(pid int, signal syscall.Signal, done func(pid int) bool) {
	r.pod.t.Helper()
	require.NoError(r.pod.t, syscall.Kill(pid, signal))
	require.Eventually(r.pod.t, func() bool { return done(pid) }, 10*time.Second, time.Millisecond)
}

// hasEnded reports whether the process pid has ended. One that nobody waited for
// stays in /proc as a zombie.
func hasEnded(pid int) bool {
	raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat")) //nolint:gosec // G304: a file of /proc
	return err != nil || strings.Contains(string(raw), ") Z ")
}

// hasStopped reports whether each thread of the process pid has stopped.
func hasStopped(pid int) bool {
	threads, err := filepath.Glob(filepath.Join("/proc", strconv.Itoa(pid), "task", "*", "stat"))
	return err == nil && len(threads) > 0 && !slices.ContainsFunc(threads, func(file string) bool {
		raw, err := os.ReadFile(file) //nolint:gosec // G304: a file of /proc
		return err == nil && !strings.Contains(string(raw), ") T ")
	})
}

// dropPackets makes the port answer nothing at all to a new connection, as a
// network policy does: nobody accepts the connections that wait, and the
// kernel drops each one it has no place for.
func (p *closedPort) dropPackets() {
	p.t.Helper()
	listener, err := p.listen(0)
	require.NoError(p.t, err)
	p.t.Cleanup(func() { _ = listener.Close() })
	for range 100 {
		waiting, err := net.DialTimeout("tcp", listener.Addr().String(), 200*time.Millisecond)
		if err != nil {
			return
		}
		p.t.Cleanup(func() { _ = waiting.Close() })
	}
	require.FailNow(p.t, "the port still takes connections")
}

// connections counts the network connections the telemetry process holds.
func (r *running) connections() int {
	r.pod.t.Helper()
	files, err := filepath.Glob(filepath.Join("/proc", strconv.Itoa(r.telemetryProcess()), "fd", "*"))
	require.NoError(r.pod.t, err)
	n := 0
	for _, file := range files {
		if name, err := os.Readlink(file); err == nil && strings.HasPrefix(name, "socket:") {
			n++
		}
	}
	return n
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
