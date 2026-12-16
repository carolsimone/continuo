//go:build integration

package workergrpc_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// connect opens a control stream showing cert, says Hello for workerID and
// returns the stream once welcomed, with the epoch Welcome carries, after
// reading the heartbeat that follows Welcome.
func (h *harness) connect(t *testing.T, cert *tls.Certificate, workerID string) (workerv1.WorkerConnection_AttemptsClient, context.CancelFunc, uint64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(hello(workerID, 1)))
	welcome, err := stream.Recv()
	require.NoError(t, err)
	accepted := welcome.GetWelcome().GetAccepted()
	require.NotNil(t, accepted, "welcome: %v", welcome)
	first, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, first.GetHeartbeat(), "the heartbeat that follows Welcome: %v", first)
	return stream, cancel, accepted.GetEpoch()
}

// ends reads stream until it ends, failing when it is still open after
// within, and returns every message it read before.
func ends(t *testing.T, stream workerv1.WorkerConnection_AttemptsClient, within time.Duration) []*workerv1.ToWorker {
	t.Helper()
	type result struct {
		msgs []*workerv1.ToWorker
		err  error
	}
	done := make(chan result, 1)
	go func() {
		var msgs []*workerv1.ToWorker
		for {
			m, err := stream.Recv()
			if err != nil {
				done <- result{msgs, err}
				return
			}
			msgs = append(msgs, m)
		}
	}()
	select {
	case r := <-done:
		assert.ErrorIs(t, r.err, io.EOF, "execution-controller ends the stream")
		return r.msgs
	case <-time.After(within):
		t.Fatalf("the stream was still open after %s", within)
	}
	return nil
}

func (h *harness) takeovers(t *testing.T, workerID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, h.db.Get(&n, `SELECT takeovers FROM worker_connections WHERE tenant_id = 'default' AND worker_id = $1`, workerID))
	return n
}

// beat sends a heartbeat on stream every 50 ms until ctx ends.
func beat(ctx context.Context, stream workerv1.WorkerConnection_AttemptsClient) {
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{}}})
			}
		}
	}()
}

// twoInstances serves two execution-controller instances, ec-a and ec-b, on
// one database, sharing one worker certificate authority.
func twoInstances(t *testing.T, opts ...func(*workergrpc.Pacing)) (*harness, *harness) {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	p := newWorkerPKI(t)
	return serve(t, db, p, "ec-a", "", nil, opts...), serve(t, db, p, "ec-b", "", nil, opts...)
}

// Two connections of one worker: the newer one, on another instance, holds
// the worker's lease; the older instance's renewal fails, and it closes its
// connection without counting a takeover, since that connection sent nothing
// more.
func TestTheNewerConnectionHoldsTheLeaseAndTheOlderInstanceCloses(t *testing.T) {
	a, b := twoInstances(t, takeoverWatch(300*time.Millisecond))
	cert := a.register(t, "worker")
	older, _, first := a.connect(t, cert, "worker")
	_, _, second := b.connect(t, cert, "worker")
	require.Greater(t, second, first)

	require.NoError(t, a.sessions.Renew(context.Background()))

	ends(t, older, 5*time.Second)
	row := a.lease(t, "worker")
	require.NotNil(t, row.HeldBy)
	assert.Equal(t, "ec-b", *row.HeldBy, "closing the older connection leaves the newer lease")
	assert.Equal(t, int64(second), row.Epoch)
	assert.Zero(t, a.takeovers(t, "worker"))
	assert.Contains(t, a.logs.String(), "a newer connection holds the worker's lease")
	assert.Equal(t, map[string]int64{"replaced": 1}, a.disconnects(t, "worker", 1),
		"the older connection broke unseen and the worker replaced it: one disconnect")
}

// A connection that keeps sending heartbeats after a newer connection took
// the worker's lease means two processes hold the worker's key: the older
// instance counts a takeover and logs both connections' source addresses
// .
func TestAHeartbeatOnTheOlderConnectionAfterATakeoverIsCounted(t *testing.T) {
	a, b := twoInstances(t, takeoverWatch(500*time.Millisecond))
	cert := a.register(t, "worker")
	older, cancelOlder, _ := a.connect(t, cert, "worker")
	oldFrom := *a.lease(t, "worker").FromAddress
	_, _, _ = b.connect(t, cert, "worker")
	newFrom := *b.lease(t, "worker").FromAddress
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	beat(ctx, older)

	require.NoError(t, a.sessions.Renew(context.Background()))

	ends(t, older, 5*time.Second)
	cancelOlder()
	assert.Equal(t, int64(1), a.takeovers(t, "worker"))
	assert.Never(t, func() bool { return len(a.disconnects(t, "worker", 0)) > 0 }, 500*time.Millisecond, 50*time.Millisecond,
		"a takeover is no disconnect")
	logs := a.logs.String()
	assert.Contains(t, logs, "Worker taken over")
	assert.Contains(t, logs, "from="+oldFrom)
	assert.Contains(t, logs, "new_from="+newFrom)
	assert.Contains(t, logs, "new_instance=ec-b")
}

// A shutdown during a takeover watch sends the watched connection no Leave,
// so a takeover is still counted.
func TestAShutdownDuringATakeoverWatchStillCountsTheTakeover(t *testing.T) {
	a, b := twoInstances(t, takeoverWatch(500*time.Millisecond), leaveAfter(100*time.Millisecond, 2*time.Second))
	cert := a.register(t, "worker")
	older, _, _ := a.connect(t, cert, "worker")
	_, _, _ = b.connect(t, cert, "worker")
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	beat(ctx, older)
	require.NoError(t, a.sessions.Renew(context.Background()))
	require.Eventually(t, func() bool { return strings.Contains(a.logs.String(), "watching this connection for a takeover") },
		5*time.Second, 10*time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, a.server.Shutdown(shutdownCtx))

	for _, m := range ends(t, older, 5*time.Second) {
		assert.Nil(t, m.GetLeave(), "the watched connection got Leave")
	}
	assert.Equal(t, int64(1), a.takeovers(t, "worker"))
}

// A normal reconnect closes the old connection before the new one opens, so
// it is no takeover.
func TestANormalReconnectIsNoTakeover(t *testing.T) {
	a, b := twoInstances(t, takeoverWatch(300*time.Millisecond))
	cert := a.register(t, "worker")
	_, cancelOlder, _ := a.connect(t, cert, "worker")
	cancelOlder()
	require.Eventually(t, func() bool { return a.lease(t, "worker").HeldBy == nil }, 5*time.Second, 20*time.Millisecond)
	_, _, _ = b.connect(t, cert, "worker")

	require.NoError(t, a.sessions.Renew(context.Background()))
	time.Sleep(500 * time.Millisecond)

	assert.Zero(t, a.takeovers(t, "worker"))
	assert.NotContains(t, a.logs.String(), "taken over")
}

// A message that was already on its way when a newer connection took the
// lease, followed by the old connection closing, is no takeover: only a
// connection still open at the end of the watch counts.
func TestAMessageInFlightBeforeTheOldConnectionClosesIsNoTakeover(t *testing.T) {
	a, b := twoInstances(t, takeoverWatch(time.Second))
	cert := a.register(t, "worker")
	older, cancelOlder, _ := a.connect(t, cert, "worker")
	_, _, _ = b.connect(t, cert, "worker")
	require.NoError(t, a.sessions.Renew(context.Background()))
	require.Eventually(t, func() bool { return strings.Contains(a.logs.String(), "watching this connection for a takeover") },
		5*time.Second, 10*time.Millisecond)

	require.NoError(t, older.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{}}}))
	time.Sleep(100 * time.Millisecond)
	cancelOlder()

	require.Eventually(t, func() bool { return strings.Contains(a.logs.String(), "Worker connection closed") }, 5*time.Second, 20*time.Millisecond)
	time.Sleep(1200 * time.Millisecond)
	assert.Zero(t, a.takeovers(t, "worker"))
	assert.NotContains(t, a.logs.String(), "taken over")
}

// Removing a worker closes its live connection within seconds, through the
// removal's notification rather than the renewal every heartbeat interval,
// and refuses its next connection and registration.
func TestARemovedWorkersConnectionClosesAtOnceAndItIsRefused(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	waker, err := pkgoutbox.NewPostgresWaker(ctx, pkgconfig.LoadPostgres(&pkgconfig.Validator{}).DSN, postgres.WorkerRemovalsChannel, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = waker.Close() })
	h := serve(t, db, newWorkerPKI(t), "ec-test", "", []workerconn.Option{workerconn.WithRemovalSignal(waker)})
	runDone := make(chan struct{})
	go func() { _ = h.sessions.Run(ctx); close(runDone) }()
	t.Cleanup(func() { cancel(); <-runDone })
	cert := h.register(t, "worker")
	stream, _, _ := h.connect(t, cert, "worker")
	time.Sleep(100 * time.Millisecond) // the first renewal of Run has run

	_, err = db.Exec(`INSERT INTO worker_removals (tenant_id, worker_id) VALUES ('default', 'worker')`)
	require.NoError(t, err)

	ends(t, stream, 3*time.Second)
	assert.Equal(t, map[string]int64{"worker_removed": 1}, h.disconnects(t, "worker", 1))
	again, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)
	require.NoError(t, again.Send(hello("worker", 1)))
	welcome, err := again.Recv()
	require.NoError(t, err)
	assert.Equal(t, string(model.WorkerConnectionRefusalWorkerRemoved), welcome.GetWelcome().GetRefusal().GetReason())
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)
	resp, err := h.dial(t, nil).Register(context.Background(), &workerv1.RegisterRequest{WorkerId: "worker", Token: token,
		CertificateRequest: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})})
	require.NoError(t, err)
	assert.Equal(t, string(model.WorkerConnectionRefusalWorkerRemoved), resp.GetRefusal().GetReason())
}

// A connection at its maximum age gets Leave naming the reason and the delay
// before the worker connects again; once the worker closes it, the lease is
// released.
func TestAConnectionAtItsMaxAgeGetsLeave(t *testing.T) {
	h := start(t, "", maxAge(200*time.Millisecond))
	cert := h.register(t, "worker")
	stream, cancel, _ := h.connect(t, cert, "worker")

	m, err := stream.Recv()

	require.NoError(t, err)
	leave := m.GetLeave()
	require.NotNil(t, leave, "message: %v", m)
	assert.Equal(t, string(model.WorkerLeaveReasonConnectionMaxAge), leave.GetReason())
	assert.Equal(t, time.Second, leave.GetReconnectAfter().AsDuration())
	cancel()
	require.Eventually(t, func() bool { return h.lease(t, "worker").HeldBy == nil }, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, map[string]int64{"connection_max_age": 1}, h.disconnects(t, "worker", 1),
		"the worker closed it, but the Leave names why it ended")
}

// A worker that does not leave after Leave has its connection closed after
// the leave grace.
func TestAWorkerThatDoesNotLeaveIsClosed(t *testing.T) {
	h := start(t, "", maxAge(100*time.Millisecond),
		leaveAfter(time.Second, 300*time.Millisecond))
	cert := h.register(t, "worker")
	stream, _, _ := h.connect(t, cert, "worker")

	msgs := ends(t, stream, 5*time.Second)

	require.NotEmpty(t, msgs)
	assert.NotNil(t, msgs[0].GetLeave())
	assert.Equal(t, map[string]int64{"connection_max_age": 1}, h.disconnects(t, "worker", 1))
}

// A shutting-down instance sends Leave to its workers spread over its leave
// window, not all at once.
func TestShutdownSpreadsLeaveOverTime(t *testing.T) {
	h := start(t, "", leaveAfter(600*time.Millisecond, 2*time.Second))
	var mu sync.Mutex
	var arrivals []time.Time
	var wg sync.WaitGroup
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		stream, cancel, _ := h.connect(t, h.register(t, id), id)
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := stream.Recv()
			if err == nil && m.GetLeave().GetReason() == string(model.WorkerLeaveReasonShutdown) {
				mu.Lock()
				arrivals = append(arrivals, time.Now())
				mu.Unlock()
			}
			cancel()
		}()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, h.server.Shutdown(ctx))
	wg.Wait()

	require.Len(t, arrivals, 3, "every worker got Leave naming the shutdown")
	for _, id := range []string{"worker-1", "worker-2", "worker-3"} {
		assert.Equal(t, map[string]int64{"shutdown": 1}, h.disconnects(t, id, 1), id)
	}
	first, last := arrivals[0], arrivals[0]
	for _, a := range arrivals {
		if a.Before(first) {
			first = a
		}
		if a.After(last) {
			last = a
		}
	}
	assert.GreaterOrEqual(t, last.Sub(first), 300*time.Millisecond, "the Leaves are spread over the window")
}

// The worker renews its certificate on the connection: the new certificate
// names the tenant and the worker of the connection's certificate.
func TestTheCertificateIsRenewedOnTheConnection(t *testing.T) {
	h := start(t, "")
	cert := h.register(t, "worker")
	stream, _, _ := h.connect(t, cert, "worker")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)

	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Renew{Renew: &workerv1.CertificateRequest{
		CertificateRequest: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}),
	}}}))
	m, err := stream.Recv()

	require.NoError(t, err)
	issued := m.GetCertificate().GetIssued()
	require.NotNil(t, issued, "message: %v", m)
	block, _ := pem.Decode(issued.GetCertificate())
	require.NotNil(t, block)
	renewed, err := x509.ParseCertificate(block.Bytes)
	require.NoError(t, err)
	assert.Equal(t, "worker", renewed.Subject.CommonName)
	assert.Equal(t, []string{"default"}, renewed.Subject.Organization)
	assert.Equal(t, "default", issued.GetTenantId())
}

// A person's request that a worker run its checks again reaches the worker
// at once as RunChecks, through the request's notification; the results the
// worker then reports are stored, each check's with its time.
func TestACheckRequestReachesTheWorkerAndItsNewResultsAreStored(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	waker, err := pkgoutbox.NewPostgresWaker(ctx, pkgconfig.LoadPostgres(&pkgconfig.Validator{}).DSN, postgres.WorkerCheckRequestsChannel, logger)
	require.NoError(t, err)
	t.Cleanup(func() { _ = waker.Close() })
	requests := postgres.NewWorkerCheckRequests(db)
	h := serve(t, db, newWorkerPKI(t), "ec-test", "", []workerconn.Option{workerconn.WithCheckRequests(requests, waker)})
	runDone := make(chan struct{})
	go func() { _ = h.sessions.Run(ctx); close(runDone) }()
	t.Cleanup(func() { cancel(); <-runDone })
	cert := h.register(t, "worker")
	stream, _, _ := h.connect(t, cert, "worker")
	require.NoError(t, stream.Send(snapshotDone()))

	require.NoError(t, requests.Request(ctx, domain.Identity{TenantID: "default", WorkerID: "worker"}))
	got := make(chan *workerv1.ToWorker, 16)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				return
			}
			got <- m
		}
	}()
	deadline := time.After(5 * time.Second)
	for found := false; !found; {
		select {
		case m := <-got:
			found = m.GetRunChecks() != nil
		case <-deadline:
			t.Fatal("RunChecks never reached the worker")
		}
	}

	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Checks{Checks: &workerv1.CheckResults{
		Ready: true, Results: []*workerv1.CheckResult{
			{Check: "kubernetes_permissions", Passed: true, CheckedAt: timestamppb.New(at)},
			{Check: "warehouse", Problem: "the login of sales (warehouse) cannot reach the warehouse", CheckedAt: timestamppb.New(at)},
			{Check: "no_such_check", Passed: true},
			{Check: "warehouse", Passed: true, CheckedAt: timestamppb.New(at)},
		}}}}))
	require.Eventually(t, func() bool {
		statuses, _, err := postgres.NewWorkerConnectionRepository(db).Statuses(ctx)
		return err == nil && len(statuses) == 1 && len(statuses[0].Checks) == 2
	}, 5*time.Second, 20*time.Millisecond, "the reported checks were never stored")
	statuses, _, err := postgres.NewWorkerConnectionRepository(db).Statuses(ctx)
	require.NoError(t, err)
	assert.Equal(t, []domain.CheckResult{
		{Check: model.WorkerCheckKubernetesPermissions, Passed: true, CheckedAt: at},
		{Check: model.WorkerCheckWarehouse, Problem: "the login of sales (warehouse) cannot reach the warehouse", CheckedAt: at},
	}, statuses[0].Checks, "a check of no worker_check word, and a second result of a check, are left out")
}
