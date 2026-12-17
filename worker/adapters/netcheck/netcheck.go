// Package netcheck is the check-network step of the network policy check's
// Job (checks.NetworkJob). Run inside the Job's pod, which the Job network
// policy limits as it limits the pod of every Job of the worker, it dials the
// worker's file port, the Kubernetes API server and the worker's status port,
// all at once, prints what each dial found, and prints last the verdict on
// them (checks.NetworkVerdict) when it names a problem, which the worker reads
// as the Job's termination message.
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

// DialTimeout bounds each dial: inside a cluster a connection the Job network
// policy admits opens within milliseconds, and one it drops never opens.
const DialTimeout = 5 * time.Second

// Run is the step: args are the worker's file address and its status
// address, each host:port, and getenv reads the pod's environment, where
// Kubernetes names the API server (KUBERNETES_SERVICE_HOST and
// KUBERNETES_SERVICE_PORT). Each dial waits at most timeout. It returns the
// step's exit code: 0 when the pod reached the file port and neither of the
// others, checks.NetworkVerdictExit otherwise, with the verdict as the last
// line it printed, and 2 for arguments it cannot read.
func Run(ctx context.Context, args []string, getenv func(string) string, timeout time.Duration, out io.Writer) int {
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
		what  string
	}{{&file, "the worker's file port"}, {&apiServer, "the Kubernetes API server"}, {&status, "the worker's status port"}}
	var wg sync.WaitGroup
	for _, t := range targets {
		if t.reach.Address != "" {
			wg.Go(func() { *t.reach = dial(ctx, t.reach.Address, timeout) })
		}
	}
	wg.Wait()
	for _, t := range targets {
		switch r := *t.reach; {
		case r.Address == "":
			_, _ = fmt.Fprintf(out, "named no address for %s\n", t.what)
		case r.Connected:
			_, _ = fmt.Fprintf(out, "reached %s (%s)\n", r.Address, t.what)
		default:
			_, _ = fmt.Fprintf(out, "did not reach %s (%s): %s\n", r.Address, t.what, r.Err)
		}
	}
	if verdict := checks.NetworkVerdict(file, apiServer, status); verdict != "" {
		_, _ = fmt.Fprintln(out, verdict)
		return checks.NetworkVerdictExit
	}
	_, _ = fmt.Fprintln(out, "a Job pod reaches the worker's file port, and neither the Kubernetes API server nor the worker's status port")
	return 0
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
