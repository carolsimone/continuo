package netcheck_test

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/netcheck"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// open returns the address of a listener that accepts connections until the
// test ends.
func open(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}

// closed returns an address on loopback where nothing listens, so a dial is
// refused at once.
func closed(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// env is the environment of the check Job's pod, naming the API server at
// addr.
func env(addr string) func(string) string {
	host, port, _ := net.SplitHostPort(addr)
	return func(name string) string {
		switch name {
		case "KUBERNETES_SERVICE_HOST":
			return host
		case "KUBERNETES_SERVICE_PORT":
			return port
		}
		return ""
	}
}

// once tries each address one time, each dial waiting at most a second.
var once = netcheck.Timing{Dial: time.Second, AfterOthers: time.Second}

// dropped is an address of 192.0.2.0/24, which is reserved for documentation:
// nothing answers there.
const dropped = "192.0.2.1:9"

// openOnce returns the address of a listener that accepts one connection and
// then stops listening, as a pod's network does that a network plugin polices
// only a moment after the pod starts.
func openOnce(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		c, err := l.Accept()
		if err == nil {
			_ = c.Close()
		}
		_ = l.Close()
	}()
	return l.Addr().String()
}

// openLater returns an address where a listener starts accepting after
// delay, as a worker's file port does while the worker starts.
func openLater(t *testing.T, delay time.Duration) string {
	t.Helper()
	addr := closed(t)
	timer := time.AfterFunc(delay, func() {
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = l.Close() })
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				_ = c.Close()
			}
		}()
	})
	t.Cleanup(func() { timer.Stop() })
	return addr
}

// lastLine is the last line out holds that is not empty: what the check Job's
// container leaves as its termination message.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}

func TestAPodThatReachesOnlyTheFileAndTheTelemetryPortPasses(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), open(t), closed(t)}, env(closed(t)), once, &out)

	assert.Equal(t, 0, code, out.String())
	assert.Contains(t, out.String(), "reached "+"127.0.0.1")
	assert.NotContains(t, out.String(), "a Job pod reached")
}

func TestAPodThatReachesTheAPIServerOrTheStatusPortFailsNamingIt(t *testing.T) {
	file, apiServer, status := open(t), open(t), open(t)

	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{file, open(t), closed(t)}, env(apiServer), once, &out)
	assert.Equal(t, 1, code)
	assert.Equal(t, "a Job pod reached the Kubernetes API server at "+apiServer+": this cluster does not enforce network policies, "+
		"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address", lastLine(out.String()))

	out.Reset()
	code = netcheck.Run(context.Background(), []string{file, open(t), status}, env(closed(t)), once, &out)
	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod reached the worker's status port at "+status)
}

// A network plugin may police a new pod only a moment after it starts: an
// address the pod reaches at first and no longer once the policy applies is
// one the policy keeps it from.
func TestAnAddressReachedOnlyBeforeThePolicyAppliesPasses(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), open(t), openOnce(t)}, env(openOnce(t)),
		netcheck.Timing{Dial: time.Second, Settle: 2 * time.Second, Every: 20 * time.Millisecond, AfterOthers: time.Second}, &out)

	assert.Equal(t, 0, code, out.String())
}

// An address the pod still reaches when the step stops trying is one the
// policy does not keep it from.
func TestAnAddressReachedUntilTheStepStopsTryingFails(t *testing.T) {
	apiServer := open(t)
	start := time.Now()
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), open(t), closed(t)}, env(apiServer),
		netcheck.Timing{Dial: time.Second, Settle: 200 * time.Millisecond, Every: 20 * time.Millisecond, AfterOthers: time.Second}, &out)

	assert.Equal(t, 1, code)
	assert.GreaterOrEqual(t, time.Since(start), 200*time.Millisecond, "the step tries until it stops trying")
	assert.Contains(t, lastLine(out.String()), "a Job pod reached the Kubernetes API server at "+apiServer)
}

// The worker's two ports may open a moment after the check Job's pod starts:
// the step tries them again until they connect.
func TestPortsThatOpenLaterPass(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{openLater(t, 100*time.Millisecond), openLater(t, 100*time.Millisecond), closed(t)}, env(closed(t)),
		netcheck.Timing{Dial: time.Second, Settle: 2 * time.Second, Every: 20 * time.Millisecond, AfterOthers: time.Second}, &out)

	assert.Equal(t, 0, code, out.String())
}

func TestAPodThatCannotReachTheFilePortFails(t *testing.T) {
	file := closed(t)
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{file, open(t), closed(t)}, env(closed(t)), once, &out)

	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod cannot reach the worker's file port at "+file+" (")
	assert.Contains(t, lastLine(out.String()), "refused")
}

func TestAPodThatNamesNoAPIServerFails(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), open(t), closed(t)}, func(string) string { return "" }, once, &out)

	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "names no Kubernetes API server (KUBERNETES_SERVICE_HOST")
}

// A dial the network drops never answers: the timeout ends it, and the four
// dials run at once, so with an address that never answers in two of them the
// step still ends within about one timeout (where the network refuses the
// documentation range at once, it ends sooner).
func TestEachDialIsBoundedByTheTimeoutAndAllRunAtOnce(t *testing.T) {
	start := time.Now()
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), open(t), dropped}, env(dropped), netcheck.Timing{Dial: 300 * time.Millisecond, AfterOthers: time.Second}, &out)

	assert.Equal(t, 0, code, out.String())
	assert.Less(t, time.Since(start), 2*time.Second)
}

// An API server on an IPv6 address is dialled as [host]:port.
func TestAnIPv6APIServerAddressIsBracketed(t *testing.T) {
	var out bytes.Buffer
	port := strconv.Itoa(1)
	getenv := func(name string) string {
		return map[string]string{"KUBERNETES_SERVICE_HOST": "::1", "KUBERNETES_SERVICE_PORT": port}[name]
	}
	code := netcheck.Run(context.Background(), []string{open(t), open(t), closed(t)}, getenv, once, &out)

	assert.Equal(t, 0, code, out.String())
	assert.Contains(t, out.String(), "[::1]:1")
}

func TestTheStepTakesTheWorkersThreeAddresses(t *testing.T) {
	var out bytes.Buffer
	assert.Equal(t, 2, netcheck.Run(context.Background(), []string{"worker.analytics.svc:8099", "10.244.0.5:8097"}, env(closed(t)), once, &out))
	assert.Contains(t, out.String(), "check-network takes the worker's file address, its telemetry address and its status address")
}

// A Job runs without the telemetry port, so the step tells that problem apart
// from the others by its exit code.
func TestAPodThatCannotReachTheTelemetryPortAloneEndsWithACodeOfItsOwn(t *testing.T) {
	telemetry := closed(t)
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), telemetry, closed(t)}, env(closed(t)), once, &out)

	assert.Equal(t, 3, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod cannot reach the worker's telemetry port at "+telemetry+" (")
	assert.Contains(t, lastLine(out.String()), "refused")
}

// With another problem beside it, the verdict on the others stays the last line,
// and the worker still reads both.
func TestAnotherProblemIsPrintedAfterTheTelemetryPorts(t *testing.T) {
	file, telemetry := closed(t), closed(t)
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{file, telemetry, closed(t)}, env(closed(t)), once, &out)

	require.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod cannot reach the worker's file port at "+file)
	outcome := checks.JobOutcome{Containers: []checks.ContainerOutcome{{Name: "network", Ended: true, ExitCode: 1, Message: out.String()}}}
	problem, tried := checks.TelemetryPortProblem(outcome)
	assert.True(t, tried)
	assert.Contains(t, problem, "a Job pod cannot reach the worker's telemetry port at "+telemetry)
}

// The worker takes no work until the step ended, and a Job runs without the
// telemetry port. So a port that gives no answer holds the step no longer than
// AfterOthers past the moment the other addresses are as they must be.
func TestASilentTelemetryPortHardlyHoldsTheStep(t *testing.T) {
	var out bytes.Buffer
	start := time.Now()
	code := netcheck.Run(context.Background(), []string{open(t), dropped, closed(t)}, env(closed(t)),
		netcheck.Timing{Dial: 5 * time.Second, Settle: 20 * time.Second, Every: 10 * time.Millisecond, AfterOthers: 200 * time.Millisecond}, &out)

	assert.Less(t, time.Since(start), 3*time.Second)
	assert.Equal(t, 3, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod cannot reach the worker's telemetry port at "+dropped+" (")
}

// The end of the tries can cut one short. The step then names what the last whole
// try met, which says more to a person than that there was no answer yet.
func TestATryCutShortDoesNotHideWhatTheOneBeforeMet(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), closed(t), closed(t)}, env(closed(t)),
		netcheck.Timing{Dial: time.Second, Settle: 5 * time.Second, Every: time.Nanosecond, AfterOthers: 50 * time.Millisecond}, &out)

	assert.Equal(t, 3, code)
	assert.Contains(t, lastLine(out.String()), "refused")
}
