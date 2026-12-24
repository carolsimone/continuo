package main

import (
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Kubernetes replaces the token while the pod runs. Each send has the one the
// file holds then.
func TestEachSendHasThePodTokenTheFileHoldsThen(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start(untilFile("heard"), port.env())
	port.waitFor(1, nodetelemetry.PortTracesPath)
	p.writeToken(podToken("two"))
	port.waitFor(2, nodetelemetry.PortTracesPath)
	p.touch("heard")
	require.Equal(t, 0, r.wait())

	sends := port.to(nodetelemetry.PortTracesPath)
	assert.Equal(t, "Bearer "+podToken("one"), sends[0].authorization)
	for _, s := range sends[1:] {
		assert.Equal(t, "Bearer "+podToken("two"), s.authorization)
	}
}

// Without its token a pod cannot prove what it is, so nothing is sent.
func TestWithoutAPodTokenNothingIsSent(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)

	r := p.start("exit 3", port.env())

	assert.Equal(t, 3, r.wait())
	assert.Empty(t, port.all())
	assert.Contains(t, r.stderr.String(), "cannot read the pod token")
}

// However the node's command ends, its exit code comes back, and mask ends as
// soon as the worker took the last send.
func TestMaskEndsWithTheCommandsExitCodeOnceTheWorkerTookTheLastSend(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		command []string
		status  int
	}{
		"a success":                    {[]string{"true"}, 0},
		"a failure":                    {[]string{"sh", "-c", "exit 3"}, 3},
		"a signal":                     {[]string{"sh", "-c", "kill -9 $$"}, 128 + int(syscall.SIGKILL)},
		"a command that cannot start":  {[]string{"no-such-program"}, 127},
		"a command that is no program": {[]string{"./cgroup"}, 127},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, port := newPod(t), newTelemetryPort(t)
			p.writeToken(podToken("one"))
			p.writeCounters(cgroupForTest, time.Second, 2*mib, mib)

			started := time.Now()
			r := p.startCommand(c.command, port.env())

			assert.Equal(t, c.status, r.wait())
			assert.Less(t, time.Since(started), 2*time.Second)
			assert.NotEmpty(t, port.lastSends())
			assert.NotContains(t, r.stderr.String(), "telemetry")
		})
	}
}

// When the worker does not take the last send, mask makes it again for at
// most 2 seconds, then ends with the command's exit code and says why in one
// line of its own, after the command's output. Before that it says nothing.
func TestMaskWaitsAtMostTwoSecondsForAWorkerThatDoesNotTakeTheLastSend(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		change func(*telemetryPort)
		url    string
		reason string
	}{
		// No program listens on port 1, and the kernel gives it to none.
		"it refuses the connection": {url: "http://127.0.0.1:1", reason: "connection refused"},
		"it never answers": {
			change: func(port *telemetryPort) { port.status = func(s *sent) int { s.hang(); return 200 } },
			reason: nodetelemetry.PortTracesPath + ": no answer in time",
		},
		"it answers with an error": {
			change: func(port *telemetryPort) { port.status = func(*sent) int { return 500 } },
			reason: "the worker answered 500 Internal Server Error",
		},
		// The 2 seconds end while the last request waits for its answer. The
		// reason is the one of the request before.
		"it answers all but the first and the last request with an error": {
			change: func(port *telemetryPort) {
				port.status = func(s *sent) int {
					if last := port.lastSends(); len(last) > 0 && (s == last[0] || s.at.Sub(last[0].at) > 1700*time.Millisecond) {
						s.hang()
					}
					return 500
				}
			},
			reason: "the worker answered 500 Internal Server Error",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPod(t)
			p.writeToken(podToken("one"))
			p.writeCounters(cgroupForTest, time.Second, 2*mib, mib)
			env := recipe.TelemetryURLEnv + "=" + c.url
			var port *telemetryPort
			if c.change != nil {
				port = newTelemetryPort(t, c.change)
				env = port.env()
			}

			// The process left behind holds the output: both waits are the same
			// 2 seconds.
			r := p.start("sleep 30 & echo working >&2; sleep 1.2; printf broken >&2; touch ended; exit 3", env)
			status := r.wait()
			waited := time.Since(p.written("ended"))

			assert.Equal(t, 3, status)
			assert.Greater(t, waited, 1500*time.Millisecond)
			assert.Less(t, waited, 3*time.Second)
			printed := lines(r.stderr.String())
			require.Len(t, printed, 3, "%q", printed)
			assert.Equal(t, []string{"working", "broken"}, printed[:2])
			assert.Contains(t, printed[2], "the worker did not take the last node telemetry")
			assert.Contains(t, printed[2], c.reason)
			if port != nil {
				requests := port.all()
				assert.Greater(t, requests[len(requests)-1].number, port.lastSends()[0].number, "the last send is made again")
			}
		})
	}
}

// A worker that comes back within the 2 seconds, such as one that restarts,
// gets the last send, and mask ends then.
func TestAWorkerThatComesBackGetsTheLastSend(t *testing.T) {
	t.Parallel()
	const away = 1200 * time.Millisecond
	for name, change := range map[string]func(*telemetryPort){
		"it took no connection": func(port *telemetryPort) { port.closedFor = away },
		"it answered with an error": func(port *telemetryPort) {
			back := time.Now().Add(away)
			port.status = func(s *sent) int {
				if s.at.Before(back) {
					return 503
				}
				return 200
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p := newPod(t)
			p.writeToken(podToken("one"))
			back := time.Now().Add(away)
			port := newTelemetryPort(t, change)

			r := p.start("exit 3", port.env())

			assert.Equal(t, 3, r.wait())
			assert.Empty(t, r.stderr.String())
			sends := port.lastSends()
			require.NotEmpty(t, sends)
			last := sends[len(sends)-1]
			assert.False(t, last.at.Before(back))
			ended := timeOf(last.runtimeSpan(t).GetEndTimeUnixNano())
			assert.True(t, ended.Before(back), "the span ends when the command did, not when the worker came back")
		})
	}
}

// A signal that reaches every process of the container ends the node's
// command. The telemetry process still tells how the attempt ended.
func TestASignalToEveryProcessLeavesTheTelemetryProcessItsLastSend(t *testing.T) {
	t.Parallel()
	p, port := newPod(t), newTelemetryPort(t)
	p.writeToken(podToken("one"))

	r := p.start("trap 'exit 7' TERM; touch ready; while :; do sleep 0.02; done", port.env())
	r.waitForFile("ready")
	port.waitFor(1, nodetelemetry.PortTracesPath)
	require.NoError(t, syscall.Kill(-r.cmd.Process.Pid, syscall.SIGTERM))

	assert.Equal(t, 7, r.wait())
	assert.NotContains(t, r.stderr.String(), "telemetry")
	assert.NotEmpty(t, port.lastSends())
}
