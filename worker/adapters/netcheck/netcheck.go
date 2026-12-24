// Package netcheck is the check-network step of the network policy check's
// Job (checks.NetworkJob). Run inside the Job's pod, which the Job network
// policy limits as it limits the pod of every Job of the worker, it tries the
// worker's file port and telemetry port, the Kubernetes API server and the
// worker's status port, all at once, each until it finds what the policy says or
// stops trying, the telemetry port hardly longer than the others, and prints what
// it found. When something is not as the policy
// says it prints its verdicts last, the one on the telemetry port
// (checks.TelemetryPortVerdict) before the one on the others
// (checks.NetworkVerdict), which the worker reads from the Job's termination
// message.
package netcheck

import (
	"context"
	"fmt"
	"io"
	"net"
	"slices"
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
	// second later), and the worker's own two ports may answer only a moment
	// after the worker starts. An address the pod must not reach is tried
	// until a dial fails, and the file and the telemetry port until a dial
	// connects, or until Settle has passed since the step started; zero tries
	// each address once. AfterOthers can end the tries of the telemetry port
	// sooner.
	Settle time.Duration
	// Every is the pause between two tries of one address.
	Every time.Duration
	// AfterOthers is how much longer than the other addresses the step tries the
	// telemetry port: the worker takes no work until the step ended, and its Jobs
	// run without that port.
	AfterOthers time.Duration
}

// DefaultTiming is the timing of the network policy check's Job: dials of 5
// seconds, tried again every second for 30 seconds, the telemetry port for at most
// 2 seconds after the others are done.
var DefaultTiming = Timing{Dial: 5 * time.Second, Settle: 30 * time.Second, Every: time.Second, AfterOthers: 2 * time.Second}

// Run is the step: args are the worker's file address, its telemetry address
// and its status address, each host:port, and getenv reads the pod's
// environment, where Kubernetes names the API server (KUBERNETES_SERVICE_HOST
// and KUBERNETES_SERVICE_PORT). It tries each address as timing says. It returns
// the step's exit code: 0 when the pod reached the file and the telemetry port
// and neither of the others, checks.TelemetryPortVerdictExit when only the
// telemetry port is not as it must be, checks.NetworkVerdictExit when another
// one is not, with the verdict as the last line it printed, and 2 for arguments
// it cannot read.
func Run(ctx context.Context, args []string, getenv func(string) string, timing Timing, out io.Writer) int {
	if len(args) != 3 || slices.Contains(args, "") {
		_, _ = fmt.Fprintf(out, "check-network takes the worker's file address, its telemetry address and its status address, each host:port, got %q\n", args)
		return 2
	}
	file, telemetry, apiServer, status := checks.Reach{Address: args[0]}, checks.Reach{Address: args[1]}, checks.Reach{}, checks.Reach{Address: args[2]}
	if host, port := getenv("KUBERNETES_SERVICE_HOST"), getenv("KUBERNETES_SERVICE_PORT"); host != "" && port != "" {
		apiServer.Address = net.JoinHostPort(host, port)
	}
	targets := []struct {
		reach *checks.Reach
		tries *int
		want  bool
		what  string
	}{{&file, new(int), true, "the worker's file port"}, {&telemetry, new(int), true, "the worker's telemetry port"}, {&apiServer, new(int), false, "the Kubernetes API server"},
		{&status, new(int), false, "the worker's status port"}}
	start := time.Now()
	telemetryCtx, giveUp := context.WithCancel(ctx)
	defer giveUp()
	var telemetryPort, others sync.WaitGroup
	for _, t := range targets {
		tryCtx, group := ctx, &others
		if t.reach == &telemetry {
			tryCtx, group = telemetryCtx, &telemetryPort
		}
		if t.reach.Address != "" {
			group.Go(func() { *t.reach, *t.tries = try(tryCtx, t.reach.Address, t.want, timing, start) })
		}
	}
	others.Wait()
	defer time.AfterFunc(timing.AfterOthers, giveUp).Stop()
	telemetryPort.Wait()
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
	code := 0
	if verdict := checks.TelemetryPortVerdict(telemetry); verdict != "" {
		_, _ = fmt.Fprintln(out, verdict)
		code = checks.TelemetryPortVerdictExit
	}
	if verdict := checks.NetworkVerdict(file, apiServer, status); verdict != "" {
		_, _ = fmt.Fprintln(out, verdict)
		code = checks.NetworkVerdictExit
	}
	if code == 0 {
		_, _ = fmt.Fprintln(out, "a Job pod reaches the worker's file and telemetry ports, and neither the Kubernetes API server nor the worker's status port")
	}
	return code
}

// try dials address until a dial connects (want) or fails (!want), until
// timing.Settle has passed since start, or until ctx ends, and returns the last
// dial's Reach and how many dials it made. A dial that the end of ctx cut short
// counts only when it is the first.
func try(ctx context.Context, address string, want bool, timing Timing, start time.Time) (checks.Reach, int) {
	var last checks.Reach
	for tries := 1; ; tries++ {
		r := dial(ctx, address, timing.Dial)
		if ctx.Err() != nil && !r.Connected && tries > 1 {
			return last, tries - 1
		}
		if r.Connected == want || time.Since(start) >= timing.Settle {
			return r, tries
		}
		last = r
		select {
		case <-ctx.Done():
			return r, tries
		case <-time.After(timing.Every):
		}
	}
}

// dial opens a TCP connection to address, waiting at most timeout and until ctx
// ends, and closes it at once.
func dial(ctx context.Context, address string, timeout time.Duration) checks.Reach {
	start := time.Now()
	conn, err := (&net.Dialer{Timeout: timeout}).DialContext(ctx, "tcp", address)
	if err != nil && ctx.Err() != nil {
		return checks.Reach{Address: address, Err: "no answer in " + time.Since(start).Round(100*time.Millisecond).String()}
	}
	if err != nil {
		return checks.Reach{Address: address, Err: err.Error()}
	}
	_ = conn.Close()
	return checks.Reach{Address: address, Connected: true}
}
