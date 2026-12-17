// Package netcheck is the check-network step of the network policy check's
// Job (checks.NetworkJob). Run inside the Job's pod, which the Job network
// policy limits as it limits the pod of every Job of the worker, it tries the
// worker's file port, the Kubernetes API server and the worker's status port,
// all at once, each until it finds what the policy says or stops trying,
// prints what it found, and prints last the verdict on them
// (checks.NetworkVerdict) when it names a problem, which the worker reads as
// the Job's termination message.
package netcheck

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/domain/checks"
)

// Timing bounds the step's tries of each address.
type Timing struct {
	// Dial bounds one dial: inside a cluster a connection the Job network
	// policy admits opens within milliseconds, and one it drops never opens.
	Dial time.Duration
	// Settle is how long the step tries an address again: a network plugin
	// may police a new pod only a moment after it starts (kindnet about a
	// second later), and the worker's file port may answer only a moment
	// after the worker starts. An address the pod must not reach is tried
	// until a dial fails, and the file port until a dial connects, or until
	// Settle has passed since the step started; zero tries each address once.
	Settle time.Duration
	// Every is the pause between two tries of one address.
	Every time.Duration
}

// DefaultTiming is the timing of the network policy check's Job: dials of 5
// seconds, tried again every second for 30 seconds.
var DefaultTiming = Timing{Dial: 5 * time.Second, Settle: 30 * time.Second, Every: time.Second}

// Run is the step: args are the worker's file address and its status
// address, each host:port, and getenv reads the pod's environment, where
// Kubernetes names the API server (KUBERNETES_SERVICE_HOST and
// KUBERNETES_SERVICE_PORT). It tries each address as timing says. It returns
// the step's exit code: 0 when the pod reached the file port and neither of
// the others, checks.NetworkVerdictExit otherwise, with the verdict as the
// last line it printed, and 2 for arguments it cannot read.
func Run(ctx context.Context, args []string, getenv func(string) string, timing Timing, out io.Writer) int {
	if len(args) != 2 || args[0] == "" || args[1] == "" {
		_, _ = fmt.Fprintf(out, "check-network takes the worker's file address and its status address, each host:port, got %q\n", args)
		return 2
	}
	file, apiServer, status := checks.Reach{Address: args[0]}, checks.Reach{}, checks.Reach{Address: args[1]}
	if host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT"); host != "" && port != "" {
		apiServer.Address = net.JoinHostPort(host, port)
	}
	targets := []struct {
		reach *checks.Reach
		tries *int
		want  bool
		what  string
	}{{&file, new(int), true, "the worker's file port"}, {&apiServer, new(int), false, "the Kubernetes API server"},
		{&status, new(int), false, "the worker's status port"}}
	start := time.Now()
	var wg sync.WaitGroup
	for _, t := range targets {
		if t.reach.Address != "" {
			wg.Go(func() { *t.reach, *t.tries = try(ctx, t.reach.Address, t.want, timing, start) })
		}
	}
	wg.Wait()
	for _, t := range targets {
		switch r := *t.reach; {
		case r.Address == "":
			_, _ = fmt.Fprintf(out, "named no address for %s\n", t.what)
		case r.Connected:
			_, _ = fmt.Fprintf(out, "reached %s (%s) at try %d\n", r.Address, t.what, *t.tries)
		default:
			_, _ = fmt.Fprintf(out, "did not reach %s (%s) at try %d: %s\n", r.Address, t.what, *t.tries, r.Err)
		}
	}
	if verdict := checks.NetworkVerdict(file, apiServer, status); verdict != "" {
		_, _ = fmt.Fprintln(out, verdict)
		return checks.NetworkVerdictExit
	}
	_, _ = fmt.Fprintln(out, "a Job pod reaches the worker's file port, and neither the Kubernetes API server nor the worker's status port")
	return 0
}

// try dials address until a dial connects (want) or fails (!want), or until
// timing.Settle has passed since start, and returns the last dial's Reach and
// how many dials it made.
func try(ctx context.Context, address string, want bool, timing Timing, start time.Time) (checks.Reach, int) {
	for tries := 1; ; tries++ {
		r := dial(ctx, address, timing.Dial)
		if r.Connected == want || time.Since(start) >= timing.Settle {
			return r, tries
		}
		select {
		case <-ctx.Done():
			return r, tries
		case <-time.After(timing.Every):
		}
	}
}

// dial opens a TCP connection to address, waiting at most timeout, and closes
// it at once.
func dial(ctx context.Context, address string, timeout time.Duration) checks.Reach {
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", address)
	if err != nil {
		return checks.Reach{Address: address, Err: err.Error()}
	}
	_ = conn.Close()
	return checks.Reach{Address: address, Connected: true}
}
