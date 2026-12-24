package connector_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/clusterkeys"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// newTelemetryCheck runs the node telemetry check over a cluster whose keys can
// be read, which counts each read in reads, until the test ends.
func newTelemetryCheck(t *testing.T, reads *atomic.Int32) *telemetrysends.Service {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"issuer":"https://kubernetes.default.svc"}`)
	})
	mux.HandleFunc("GET /openid/v1/jwks", func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		_, _ = io.WriteString(w, `{"keys":[{"kty":"EC","crv":"P-256","kid":"key-1","alg":"ES256","use":"sig",`+
			`"x":"f83OJ3D2xF1Bg8vub9tLe1gHMzV76e8Tus9uPHvRVEU","y":"x_FEzRu9m36HLN_tue659LNpXW6pCyStikYjKIWI5a0"}]}`)
	})
	server := httptest.NewServer(mux)
	clientset, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	check := telemetrysends.New(telemetrysends.Config{PortIsTried: true}, clusterkeys.New(clientset), nil, nil, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); check.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the check never ended")
		}
		server.Close()
	})
	check.PortTried("")
	require.Eventually(t, func() bool { return check.Result().Passed }, 5*time.Second, time.Millisecond, "the first read of the keys")
	return check
}

// A worker that can take no node telemetry reports it as a failed check, and
// stays ready: it takes work as before.
func TestAFailedNodeTelemetryCheckIsReportedAndLeavesTheWorkerReady(t *testing.T) {
	check := newTelemetryCheck(t, &atomic.Int32{})
	check.PortTried("a Job pod cannot reach the port")
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithNodeTelemetryCheck(check))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	hello := recvHello(t, s)
	assert.True(t, hello.Ready)
	assert.Empty(t, hello.FailedCheck)
	res := resultOf(hello.Results, pkgmodel.WorkerCheckNodeTelemetry)
	assert.True(t, res.Failed())
	assert.Equal(t, "a Job pod cannot reach the port", res.Problem)

	check.PortTried("")
	require.Eventually(t, func() bool {
		c := nextChecks(t, s, 5*time.Second)
		return c != nil && c.Ready && resultOf(c.Results, pkgmodel.WorkerCheckNodeTelemetry).Passed
	}, 5*time.Second, time.Millisecond, "the check that passes again is reported")
}

// RunChecks from execution-controller reads the cluster's keys again: a person
// on the worker page sees the new result.
func TestRunChecksReadsTheClustersKeysAgain(t *testing.T) {
	var reads atomic.Int32
	check := newTelemetryCheck(t, &reads)
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.DiscardHandler),
		connector.WithPolicy(holdingPolicy(t)), connector.WithNodeTelemetryCheck(check))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	before := resultOf(recvHello(t, s).Results, pkgmodel.WorkerCheckNodeTelemetry).CheckedAt
	require.EqualValues(t, 1, reads.Load())

	s.incoming <- protocol.Incoming{RunChecks: true}

	require.Eventually(t, func() bool {
		c := nextChecks(t, s, 5*time.Second)
		return c != nil && resultOf(c.Results, pkgmodel.WorkerCheckNodeTelemetry).CheckedAt.After(before)
	}, 5*time.Second, time.Millisecond, "the new result is reported")
	assert.EqualValues(t, 2, reads.Load())
}
