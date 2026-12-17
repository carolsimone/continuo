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

// lastLine is the last line out holds that is not empty: what the check Job's
// container leaves as its termination message.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}

func TestAPodThatReachesOnlyTheFilePortPasses(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), closed(t)}, env(closed(t)), time.Second, &out)

	assert.Equal(t, 0, code, out.String())
	assert.Contains(t, out.String(), "reached "+"127.0.0.1")
	assert.NotContains(t, out.String(), "a Job pod reached")
}

func TestAPodThatReachesTheAPIServerOrTheStatusPortFailsNamingIt(t *testing.T) {
	file, apiServer, status := open(t), open(t), open(t)

	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{file, closed(t)}, env(apiServer), time.Second, &out)
	assert.Equal(t, 1, code)
	assert.Equal(t, "a Job pod reached the Kubernetes API server at "+apiServer+": this cluster does not enforce network policies, "+
		"the worker's namespace has no Job network policy, or a destination of the Job network policy holds that address", lastLine(out.String()))

	out.Reset()
	code = netcheck.Run(context.Background(), []string{file, status}, env(closed(t)), time.Second, &out)
	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod reached the worker's status port at "+status)
}

func TestAPodThatCannotReachTheFilePortFails(t *testing.T) {
	file := closed(t)
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{file, closed(t)}, env(closed(t)), time.Second, &out)

	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "a Job pod cannot reach the worker's file port at "+file+" (")
	assert.Contains(t, lastLine(out.String()), "refused")
}

func TestAPodThatNamesNoAPIServerFails(t *testing.T) {
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), closed(t)}, func(string) string { return "" }, time.Second, &out)

	assert.Equal(t, 1, code)
	assert.Contains(t, lastLine(out.String()), "names no Kubernetes API server (KUBERNETES_SERVICE_HOST")
}

// A dial the network drops never answers: the timeout ends it, and the three
// dials run at once, so with an address that never answers in two of them the
// step still ends within about one timeout (where the network refuses the
// documentation range at once, it ends sooner).
func TestEachDialIsBoundedByTheTimeoutAndAllRunAtOnce(t *testing.T) {
	// 192.0.2.0/24 is reserved for documentation: nothing answers there.
	dropped := net.JoinHostPort("192.0.2.1", "9")
	start := time.Now()
	var out bytes.Buffer
	code := netcheck.Run(context.Background(), []string{open(t), dropped}, env(dropped), 300*time.Millisecond, &out)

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
	code := netcheck.Run(context.Background(), []string{open(t), closed(t)}, getenv, time.Second, &out)

	assert.Equal(t, 0, code, out.String())
	assert.Contains(t, out.String(), "[::1]:1")
}

func TestTheStepTakesTheFileAndTheStatusAddress(t *testing.T) {
	var out bytes.Buffer
	assert.Equal(t, 2, netcheck.Run(context.Background(), []string{"worker.analytics.svc:8099"}, env(closed(t)), time.Second, &out))
	assert.Contains(t, out.String(), "check-network takes the worker's file address and its status address")
}
