package e2e

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The worker's forward proxy, the compose service worker-proxy
// (tests/e2e/worker-proxy): its tunnelling port, which the worker Deployment
// names in HTTPS_PROXY, its inspecting port, both published on the docker
// bridge's gateway, and the authority that signs the certificates the
// inspecting port shows.
const (
	workerTunnelPort     = 3128
	workerInspectingPort = 3129
	inspectingAuthority  = "CN=continuo e2e inspecting proxy"
)

// workerProxyAddress is the host:port at which the worker in kind reaches the
// given port of worker-proxy: the port on the docker bridge's gateway, the
// address tests/e2e/deploy-worker.sh writes into the worker's HTTPS_PROXY.
func workerProxyAddress(t *testing.T, ctx context.Context, port int) string {
	t.Helper()
	return net.JoinHostPort(dockerBridgeGateway(t, ctx), strconv.Itoa(port))
}

// workerStatus is the body of the worker's /status.
type workerStatus struct {
	Connection string `json:"connection"`
	Proxy      string `json:"proxy"`
	Problem    string `json:"problem"`
}

// liveWorkerPod names the worker pod that is not being deleted, empty while
// there is none.
func liveWorkerPod(ctx context.Context) (string, error) {
	out, err := kubectlOut(ctx, "get", "pods", "-l", "app=worker", "-o", "json")
	if err != nil {
		return "", fmt.Errorf("%w: %s", err, out)
	}
	var pods struct {
		Items []struct {
			Metadata struct {
				Name              string  `json:"name"`
				DeletionTimestamp *string `json:"deletionTimestamp"`
			} `json:"metadata"`
			Status struct {
				Phase string `json:"phase"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal([]byte(out), &pods); err != nil {
		return "", err
	}
	for _, p := range pods.Items {
		if p.Metadata.DeletionTimestamp == nil && p.Status.Phase == "Running" {
			return p.Metadata.Name, nil
		}
	}
	return "", nil
}

// workerPodGet reads path on port of the worker pod pod, through the
// Kubernetes API server's proxy to the pod.
func workerPodGet(ctx context.Context, pod string, port int, path string) (string, error) {
	return kubectlOut(ctx, "get", "--raw", fmt.Sprintf("/api/v1/namespaces/default/pods/%s:%d/proxy%s", pod, port, path))
}

// waitForWorkerStatus waits until the live worker pod's /status satisfies ok,
// and returns it. execution-controller takes the worker's lease before it
// sends Welcome, so the worker reports its connection open a moment after the
// lease shows it held.
func waitForWorkerStatus(t *testing.T, ctx context.Context, ok func(workerStatus) bool, what string) (string, workerStatus) {
	t.Helper()
	var pod string
	var status workerStatus
	pollUntilDescribed(t, ctx, 2*time.Minute, time.Second, func() (bool, error) {
		var err error
		pod, err = liveWorkerPod(ctx)
		if err != nil || pod == "" {
			return false, err
		}
		status, err = readWorkerStatus(ctx, pod)
		return err == nil && ok(status), nil
	}, func() string { return fmt.Sprintf("the worker's /status never showed %s: %+v", what, status) })
	return pod, status
}

func readWorkerStatus(ctx context.Context, pod string) (workerStatus, error) {
	out, err := workerPodGet(ctx, pod, 8097, "/status")
	if err != nil {
		return workerStatus{}, fmt.Errorf("%w: %s", err, out)
	}
	var s workerStatus
	err = json.Unmarshal([]byte(out), &s)
	return s, err
}

// setWorkerProxy points the worker deployment's HTTPS_PROXY at proxy and
// waits until the new worker pod has rolled out.
func setWorkerProxy(t *testing.T, ctx context.Context, proxy string) {
	t.Helper()
	out, err := kubectlOut(ctx, "set", "env", "deployment/worker", "HTTPS_PROXY="+proxy)
	require.NoError(t, err, out)
	out, err = kubectlOut(ctx, "rollout", "status", "deployment/worker", "--timeout=180s")
	require.NoError(t, err, out)
}

// inspectedConnections is the worker's count of connections a proxy opened,
// from its own metrics.
var inspectedConnections = regexp.MustCompile(`(?m)^continuo_worker_connections_total\{[^}]*result="inspected"[^}]*\} (\d+)`)

// TestE2E_Worker_ConnectsThroughATunnellingProxy proves that the worker in
// kind, which every run sends through the tunnelling port of worker-proxy,
// connects through it unopened: the address execution-controller recorded for
// its connection is the proxy container's, mutual TLS held, and its /status
// names the proxy with the connection open.
func TestE2E_Worker_ConnectsThroughATunnellingProxy(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyK8sAvailable(t, ctx)

	waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)
	proxyAddresses := containerAddresses(t, ctx, workerProxyContainer)
	var from sql.NullString
	require.NoError(t, clients.executionDB.GetContext(ctx, &from,
		`SELECT from_address FROM worker_connections WHERE tenant_id = 'default' AND worker_id = 'worker'`))
	host, _, err := net.SplitHostPort(from.String)
	require.NoError(t, err, "from_address %q", from.String)
	require.Contains(t, proxyAddresses, host, "the worker's connection reaches execution-controller from the proxy container")
	want := workerStatus{Connection: "open", Proxy: workerProxyAddress(t, ctx, workerTunnelPort)}
	waitForWorkerStatus(t, ctx, func(s workerStatus) bool { return s == want }, fmt.Sprintf("%+v", want))
}

// TestE2E_Worker_AnInspectingProxyIsNamed proves what the worker does behind a
// proxy that opens its traffic:
//
//	the worker is connected → HTTPS_PROXY moves to worker-proxy's inspecting
//	port → the connection never opens: the lease stays unheld at the same
//	epoch, and the worker's log and /status say "a proxy inspects traffic to
//	execution-controller:50057; add it to the inspection exclusion list",
//	naming the proxy and the authority of the certificate it received; its
//	metrics count the connection as inspected
//	→ HTTPS_PROXY moves back to the tunnelling port → it connects again and
//	  the problem clears.
func TestE2E_Worker_AnInspectingProxyIsNamed(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping E2E test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	verifyK8sAvailable(t, ctx)
	tunnel := workerProxyAddress(t, ctx, workerTunnelPort)
	inspecting := workerProxyAddress(t, ctx, workerInspectingPort)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if out, err := kubectlOut(ctx, "set", "env", "deployment/worker", "HTTPS_PROXY=http://"+tunnel); err != nil {
			t.Logf("point the worker back at the tunnelling proxy: %v: %s", err, out)
		}
		if out, err := kubectlOut(ctx, "rollout", "status", "deployment/worker", "--timeout=180s"); err != nil {
			t.Logf("wait for the worker to roll out: %v: %s", err, out)
		}
	})
	connected := waitForWorkerConnected(t, ctx, clients, 0, 3*time.Minute)

	setWorkerProxy(t, ctx, "http://"+inspecting)
	want := `a proxy inspects traffic to execution-controller:50057; add it to the inspection exclusion list ` +
		`(proxy ` + inspecting + `; the certificate received is issued by "` + inspectingAuthority + `")`
	pod, status := waitForWorkerStatus(t, ctx, func(s workerStatus) bool { return s.Problem == want }, "the inspecting proxy named")
	require.Equal(t, workerStatus{Connection: "closed", Proxy: inspecting, Problem: want}, status)

	logs, err := kubectlOut(ctx, "logs", pod)
	require.NoError(t, err, logs)
	require.Contains(t, logs, `"level":"ERROR","msg":`+strconv.Quote(want), "the worker's log names the inspecting proxy")

	metrics, err := workerPodGet(ctx, pod, 9464, "/metrics")
	require.NoError(t, err, metrics)
	m := inspectedConnections.FindStringSubmatch(metrics)
	require.NotNil(t, m, "the worker exports its inspected connections")
	n, err := strconv.Atoi(m[1])
	require.NoError(t, err)
	require.Positive(t, n, "the worker counts the inspected connections")

	// The connection never opens: the old pod's connection closed when it
	// stopped, and the new pod's never takes the lease.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		l, err := readWorkerLease(ctx, clients)
		require.NoError(t, err)
		require.False(t, l.HeldBy.Valid, "a worker behind an inspecting proxy took its lease: %s", l)
		require.Equal(t, connected.Epoch, l.Epoch, "a worker behind an inspecting proxy raised the epoch: %s", l)
		time.Sleep(time.Second)
	}

	setWorkerProxy(t, ctx, "http://"+tunnel)
	waitForWorkerConnected(t, ctx, clients, connected.Epoch, 3*time.Minute)
	recovered := workerStatus{Connection: "open", Proxy: tunnel}
	waitForWorkerStatus(t, ctx, func(s workerStatus) bool { return s == recovered },
		fmt.Sprintf("the worker connected again with no problem, %+v", recovered))
}
