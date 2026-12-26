//go:build integration

package workergrpc_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/pki"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// token registers a worker for the tenant default, and globexToken one for
// the tenant globex.
const (
	token       = "standing-token"
	globexToken = "globex-standing-token"
)

// tokenOf is the standing token of each tenant the harness registers workers
// for.
var tokenOf = map[string]string{"default": token, "globex": globexToken}

// harness is one execution-controller instance's worker port, served on a
// real gRPC connection over TLS, with its leases in Postgres.
type harness struct {
	db       *sqlx.DB
	addr     string
	caPool   *x509.CertPool
	instance string
	sessions *workerconn.Sessions
	server   *workergrpc.Server
	logs     *syncBuffer
	// wake signals the sessions that a worker has new intents, when the
	// harness's sessions listen for it.
	wake wakeSignal
}

// workerPKI is the worker certificate authority and the server TLS settings
// every instance of one test shares.
type workerPKI struct {
	authority *pki.Authority
	tls       *tls.Config
	pool      *x509.CertPool
}

// syncBuffer collects log lines written from several goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newCA(t testing.TB) (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "worker CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return cert, key, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func serverCert(t testing.TB, ca *x509.Certificate, caKey *ecdsa.PrivateKey) ([]byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "execution-controller"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

// heartbeat, takeoverWatch, leaveAfter and maxAge shorten the worker port's
// pacing for a test.
func heartbeat(interval, silence time.Duration) func(*workergrpc.Pacing) {
	return func(p *workergrpc.Pacing) { p.Heartbeat, p.Silence = interval, silence }
}

func takeoverWatch(d time.Duration) func(*workergrpc.Pacing) {
	return func(p *workergrpc.Pacing) { p.TakeoverWatch = d }
}

func leaveAfter(window, grace time.Duration) func(*workergrpc.Pacing) {
	return func(p *workergrpc.Pacing) { p.LeaveWindow, p.LeaveGrace = window, grace }
}

func maxAge(d time.Duration) func(*workergrpc.Pacing) {
	return func(p *workergrpc.Pacing) { p.MaxAge = func() time.Duration { return d } }
}

func newWorkerPKI(t testing.TB) workerPKI {
	t.Helper()
	ca, caKey, caPEM, caKeyPEM := newCA(t)
	certPEM, keyPEM := serverCert(t, ca, caKey)
	authority, err := pki.LoadAuthority(caPEM, caKeyPEM)
	require.NoError(t, err)
	tlsCfg, err := pki.ServerTLS(certPEM, keyPEM, caPEM)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return workerPKI{authority: authority, tls: tlsCfg, pool: pool}
}

func start(t testing.TB, version string, opts ...func(*workergrpc.Pacing)) *harness {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	return serve(t, db, newWorkerPKI(t), "ec-test", version, nil, opts...)
}

// serve starts the worker port of the instance named instance on db.
func serve(t testing.TB, db *sqlx.DB, p workerPKI, instance, version string, sessionOpts []workerconn.Option, opts ...func(*workergrpc.Pacing)) *harness {
	t.Helper()
	return serveWith(t, db, p, instance, version, sessionOpts, nil, opts...)
}

// serveWith is serve, the worker port built with serverOpts.
func serveWith(t testing.TB, db *sqlx.DB, p workerPKI, instance, version string, sessionOpts []workerconn.Option,
	serverOpts []workergrpc.Option, opts ...func(*workergrpc.Pacing)) *harness {
	t.Helper()
	return serveJudging(t, db, p, instance, domain.NewJudge(version, 1), sessionOpts, serverOpts, opts...)
}

// serveJudging is serveWith, the instance taking the Hellos judge takes.
func serveJudging(t testing.TB, db *sqlx.DB, p workerPKI, instance string, judge domain.Judge, sessionOpts []workerconn.Option,
	serverOpts []workergrpc.Option, opts ...func(*workergrpc.Pacing)) *harness {
	t.Helper()
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	repo := postgres.NewWorkerConnectionRepository(db)
	sessions := workerconn.NewSessions(repo, postgres.NewDatabaseClock(db), judge, instance, logger, sessionOpts...)
	tokens, err := pki.NewStandingTokens(tokenOf)
	require.NoError(t, err)
	registrar := workerconn.NewRegistrar(tokens, p.authority, repo, time.Hour)
	pacing := workergrpc.DefaultPacing()
	for _, o := range opts {
		o(&pacing)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := workergrpc.NewServer(lis, p.tls, registrar, sessions, pacing, logger, serverOpts...)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	_, port, err := net.SplitHostPort(srv.Addr())
	require.NoError(t, err)
	return &harness{db: db, addr: "127.0.0.1:" + port, caPool: p.pool, instance: instance,
		sessions: sessions, server: srv, logs: logs}
}

// dial opens a connection that trusts the worker certificate authority and
// shows cert when it is set.
func (h *harness) dial(t testing.TB, cert *tls.Certificate) workerv1.WorkerConnectionClient {
	t.Helper()
	cfg := &tls.Config{RootCAs: h.caPool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{*cert}
	}
	conn, err := grpc.NewClient(h.addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return workerv1.NewWorkerConnectionClient(conn)
}

// register makes a key, registers the worker of the tenant default with it
// and returns the key pair the worker then shows.
func (h *harness) register(t testing.TB, workerID string) *tls.Certificate {
	t.Helper()
	return h.registerAs(t, "default", workerID)
}

// registerAs registers the worker workerID with the standing token of
// tenant, and returns the key pair it then shows.
func (h *harness) registerAs(t testing.TB, tenant, workerID string) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)
	resp, err := h.dial(t, nil).Register(context.Background(), &workerv1.RegisterRequest{
		WorkerId: workerID, Token: tokenOf[tenant],
		CertificateRequest: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}),
	})
	require.NoError(t, err)
	reg := resp.GetRegistered()
	require.NotNil(t, reg, "registration refused: %v", resp.GetRefusal())
	assert.Equal(t, tenant, reg.GetTenantId())
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	pair, err := tls.X509KeyPair(reg.GetCertificate(), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}))
	require.NoError(t, err)
	return &pair
}

func hello(workerID string, protocols ...uint32) *workerv1.FromWorker {
	return &workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Hello{Hello: &workerv1.Hello{
		WorkerId: workerID, Version: "0.27.0", ProtocolVersions: protocols, RecipeVersions: []uint32{1},
		JobCapacity: 8, Checks: &workerv1.CheckResults{Ready: true},
	}}}
}

type leaseRow struct {
	HeldBy            *string    `db:"held_by_instance"`
	Epoch             int64      `db:"epoch"`
	ValidUntil        *time.Time `db:"valid_until"`
	DisconnectedSince *time.Time `db:"disconnected_since"`
	FromAddress       *string    `db:"from_address"`
}

func (h *harness) lease(t testing.TB, workerID string) leaseRow {
	t.Helper()
	return h.leaseOf(t, "default", workerID)
}

// leaseOf is the lease of tenant's worker workerID.
func (h *harness) leaseOf(t testing.TB, tenant, workerID string) leaseRow {
	t.Helper()
	var r leaseRow
	require.NoError(t, h.db.Get(&r, `SELECT held_by_instance, epoch, valid_until, disconnected_since, from_address
		FROM worker_connections WHERE tenant_id = $1 AND worker_id = $2`, tenant, workerID))
	return r
}

// disconnects returns how many connections of the worker ended, by reason,
// once that many have ended in all; it fails when they do not within 5
// seconds.
func (h *harness) disconnects(t testing.TB, workerID string, want int) map[string]int64 {
	t.Helper()
	got := map[string]int64{}
	require.Eventually(t, func() bool {
		rows, err := h.db.Query(`SELECT reason, total FROM worker_disconnects WHERE tenant_id = 'default' AND worker_id = $1`, workerID)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		got = map[string]int64{}
		var n int64
		for rows.Next() {
			var reason string
			var total int64
			require.NoError(t, rows.Scan(&reason, &total))
			got[reason] = total
			n += total
		}
		return n >= int64(want)
	}, 5*time.Second, 20*time.Millisecond)
	return got
}

// A worker registers with the standing token, connects with the certificate
// it got, and is welcomed with the epoch of the lease its row now shows held
// by this instance.
func TestAWorkerRegistersConnectsAndHoldsItsLease(t *testing.T) {
	h := start(t, "0.27.0")
	cert := h.register(t, "worker")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)

	require.NoError(t, stream.Send(hello("worker", 1)))
	welcome, err := stream.Recv()

	require.NoError(t, err)
	accepted := welcome.GetWelcome().GetAccepted()
	require.NotNil(t, accepted, "welcome: %v", welcome)
	assert.Equal(t, uint64(1), accepted.GetEpoch())
	row := h.lease(t, "worker")
	require.NotNil(t, row.HeldBy)
	assert.Equal(t, h.instance, *row.HeldBy)
	assert.Equal(t, int64(1), row.Epoch)
	require.NotNil(t, row.ValidUntil)
	assert.True(t, row.ValidUntil.After(time.Now()))
	require.NotNil(t, row.FromAddress)
	assert.Contains(t, *row.FromAddress, "127.0.0.1:")

	// A second connection takes the lease at the next epoch.
	cancel()
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	stream2, err := h.dial(t, cert).Attempts(ctx2)
	require.NoError(t, err)
	require.NoError(t, stream2.Send(hello("worker", 1)))
	welcome, err = stream2.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(2), welcome.GetWelcome().GetAccepted().GetEpoch())
}

// Each tenant's standing token registers a worker for that tenant, so
// globex's worker and the default tenant's, both named worker, are two
// workers, each holding a lease of its own.
func TestAWorkerRegistersForTheTenantItsTokenNames(t *testing.T) {
	h := start(t, "0.27.0")
	defaultCert := h.register(t, "worker")
	globexCert := h.registerAs(t, "globex", "worker")

	for _, cert := range []*tls.Certificate{defaultCert, globexCert} {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stream, err := h.dial(t, cert).Attempts(ctx)
		require.NoError(t, err)
		require.NoError(t, stream.Send(hello("worker", 1)))
		welcome, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, welcome.GetWelcome().GetAccepted(), "welcome: %v", welcome)
		assert.Equal(t, uint64(1), welcome.GetWelcome().GetAccepted().GetEpoch(), "each tenant's worker takes its own lease")
	}
	for _, tenant := range []string{"default", "globex"} {
		row := h.leaseOf(t, tenant, "worker")
		require.NotNil(t, row.HeldBy, tenant)
		assert.Equal(t, int64(1), row.Epoch, tenant)
	}
}

// Register is the only call accepted without a worker certificate (K64).
func TestEveryCallButRegisterNeedsAWorkerCertificate(t *testing.T) {
	h := start(t, "")
	stream, err := h.dial(t, nil).Attempts(context.Background())
	if err == nil {
		_, err = stream.Recv()
	}
	require.Error(t, err)
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestARefusedRegistrationIsAMessage(t *testing.T) {
	h := start(t, "")
	resp, err := h.dial(t, nil).Register(context.Background(), &workerv1.RegisterRequest{
		WorkerId: "worker", Token: "wrong", CertificateRequest: []byte("x"),
	})
	require.NoError(t, err)
	require.NotNil(t, resp.GetRefusal())
	assert.Equal(t, string(model.WorkerConnectionRefusalTokenRefused), resp.GetRefusal().GetReason())
}

// execution-controller speaks one protocol, the one it was built with: a
// worker of the protocol before it is refused, with the version to upgrade
// to, and takes no lease.
func TestAWorkerOfTheProtocolBeforeIsRefusedNamingTheVersion(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	h := serveJudging(t, db, newWorkerPKI(t), "ec-test", domain.NewJudge("0.28.0", workerprotocol.ProtocolVersion), nil, nil)
	cert := h.register(t, "worker")
	stream, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)

	require.NoError(t, stream.Send(hello("worker", workerprotocol.ProtocolVersion-1)))
	welcome, err := stream.Recv()

	require.NoError(t, err)
	refusal := welcome.GetWelcome().GetRefusal()
	require.NotNil(t, refusal)
	assert.Equal(t, string(model.WorkerConnectionRefusalProtocolUnsupported), refusal.GetReason())
	assert.Equal(t, "0.28.0", refusal.GetUpgradeTo())
	_, err = stream.Recv()
	assert.ErrorIs(t, err, io.EOF, "the server ends the stream after the refusal")
	var n int
	require.NoError(t, h.db.Get(&n, `SELECT count(*) FROM worker_connections`))
	assert.Zero(t, n)
}

// The tenant and the worker come from the certificate: a Hello for another
// worker is refused.
func TestAHelloForAnotherWorkerIsRefused(t *testing.T) {
	h := start(t, "")
	cert := h.register(t, "worker")
	stream, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)

	require.NoError(t, stream.Send(hello("someone-else", 1)))
	welcome, err := stream.Recv()

	require.NoError(t, err)
	assert.Equal(t, string(model.WorkerConnectionRefusalWorkerMismatch), welcome.GetWelcome().GetRefusal().GetReason())
}

// A closed connection clears the worker's lease and records when it closed.
func TestAClosedConnectionClearsTheLease(t *testing.T) {
	h := start(t, "")
	cert := h.register(t, "worker")
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(hello("worker", 1)))
	_, err = stream.Recv()
	require.NoError(t, err)

	cancel()

	require.Eventually(t, func() bool {
		r := h.lease(t, "worker")
		return r.HeldBy == nil && r.ValidUntil == nil && r.DisconnectedSince != nil
	}, 5*time.Second, 50*time.Millisecond)
	assert.Equal(t, map[string]int64{"worker_closed": 1}, h.disconnects(t, "worker", 1))
	// The connection's source address is logged when it opens and when it
	// closes.
	from := *h.lease(t, "worker").FromAddress
	require.Eventually(t, func() bool { return strings.Contains(h.logs.String(), "Worker connection closed") }, 5*time.Second, 20*time.Millisecond)
	for _, line := range strings.Split(h.logs.String(), "\n") {
		if strings.Contains(line, "Worker connected") || strings.Contains(line, "Worker connection closed") {
			assert.Contains(t, line, "from="+from)
		}
	}
}

// execution-controller sends heartbeats that carry the database's clock, and
// closes a connection that stays silent for three heartbeat intervals.
func TestHeartbeatsCarryTheDatabaseClockAndSilenceClosesTheConnection(t *testing.T) {
	h := start(t, "", heartbeat(100*time.Millisecond, 300*time.Millisecond))
	cert := h.register(t, "worker")
	stream, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)
	require.NoError(t, stream.Send(hello("worker", 1)))
	_, err = stream.Recv()
	require.NoError(t, err)

	hb, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, hb.GetHeartbeat())
	var dbNow time.Time
	require.NoError(t, h.db.Get(&dbNow, `SELECT now()`))
	assert.WithinDuration(t, dbNow, hb.GetHeartbeat().GetSentAt().AsTime(), 2*time.Second)

	for {
		_, err = stream.Recv()
		if err != nil {
			break
		}
	}
	assert.ErrorIs(t, err, io.EOF, "the server closes the silent connection")
	require.Eventually(t, func() bool { return h.lease(t, "worker").HeldBy == nil }, 5*time.Second, 50*time.Millisecond)
	assert.Equal(t, map[string]int64{"missed_heartbeats": 1}, h.disconnects(t, "worker", 1))
}

// Welcome carries the first heartbeat, which answers Hello: when Hello left
// the worker, on the worker's own clock, and on the database's clock when
// Hello arrived and when Welcome left. So the worker knows how far its clock
// is off before any intent reaches it, and can refuse a Run with clock_off.
func TestWelcomeAnswersHellosClock(t *testing.T) {
	h := start(t, "", heartbeat(time.Minute, 5*time.Minute))
	cert := h.register(t, "worker")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	hi := hello("worker", 1)
	anHourAhead := time.Now().Add(time.Hour)
	hi.GetHello().SentAt = timestamppb.New(anHourAhead)
	require.NoError(t, stream.Send(hi))
	welcome, err := stream.Recv()
	require.NoError(t, err)

	hb := welcome.GetWelcome().GetAccepted().GetHeartbeat()
	require.NotNil(t, hb, "welcome: %v", welcome)
	assert.True(t, anHourAhead.Equal(hb.GetWorkerSentAt().AsTime()), "the worker's own time comes back as it sent it")
	var dbNow time.Time
	require.NoError(t, h.db.Get(&dbNow, `SELECT now()`))
	assert.WithinDuration(t, dbNow, hb.GetReceivedAt().AsTime(), 2*time.Second)
	assert.WithinDuration(t, dbNow, hb.GetSentAt().AsTime(), 2*time.Second)
	assert.True(t, hb.GetReceivedAt().AsTime().Before(hb.GetSentAt().AsTime()), "Hello arrived before Welcome left")
}

// Each heartbeat answers the last message of the worker that carried its
// clock: it brings that time back, with when the message arrived and when the
// heartbeat left, on the database's clock, so the worker can take off the
// time execution-controller held the message.
func TestEachHeartbeatAnswersTheWorkersLastOne(t *testing.T) {
	h := start(t, "", heartbeat(100*time.Millisecond, time.Minute))
	stream, _, _ := h.connect(t, h.register(t, "worker"), "worker")

	next := func() *workerv1.Heartbeat {
		m, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, m.GetHeartbeat(), "got %T", m.GetBody())
		return m.GetHeartbeat()
	}
	answerTo := func(workers time.Time) *workerv1.Heartbeat {
		require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{
			Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.New(workers)}}}))
		for range 50 {
			if hb := next(); hb.GetWorkerSentAt() != nil && workers.Equal(hb.GetWorkerSentAt().AsTime()) {
				return hb
			}
		}
		t.Fatalf("no heartbeat answers the worker's of %s", workers)
		return nil
	}

	held := func(hb *workerv1.Heartbeat) time.Duration {
		return hb.GetSentAt().AsTime().Sub(hb.GetReceivedAt().AsTime())
	}

	anHourAhead := time.Now().Add(time.Hour)
	first := answerTo(anHourAhead)
	again := next()
	assert.True(t, anHourAhead.Equal(again.GetWorkerSentAt().AsTime()), "the worker sent no newer one")
	assert.Greater(t, held(again), held(first), "the worker's heartbeat arrived once, however often it is answered")

	newer := answerTo(anHourAhead.Add(time.Second))
	assert.True(t, newer.GetReceivedAt().AsTime().After(first.GetReceivedAt().AsTime()), "the newer one arrived later")
}

// A worker's heartbeat is answered at once, not with execution-controller's own
// next one, here an hour away: the exchange lasts one round trip, so a clock
// that was set meanwhile shows at the worker's next heartbeat.
func TestAWorkersHeartbeatIsAnsweredAtOnce(t *testing.T) {
	h := start(t, "", heartbeat(time.Hour, 5*time.Hour))
	stream, cancel, _ := h.connect(t, h.register(t, "worker"), "worker")
	defer time.AfterFunc(5*time.Second, cancel).Stop()
	left := time.Now()
	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{
		Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.New(left)}}}))

	m, err := stream.Recv()

	require.NoError(t, err)
	require.NotNil(t, m.GetHeartbeat(), "got %T", m.GetBody())
	assert.True(t, left.Equal(m.GetHeartbeat().GetWorkerSentAt().AsTime()))
}

// A message of the worker arrives when it reaches execution-controller, not
// when it is handled. Here the worker's check results wait 300 ms for a lock on
// the worker's row, and its heartbeat waits behind them: it arrived before the
// lock was released.
func TestAWorkersHeartbeatArrivesBeforeItIsHandled(t *testing.T) {
	h := start(t, "", heartbeat(time.Hour, 5*time.Hour))
	stream, cancel, _ := h.connect(t, h.register(t, "worker"), "worker")
	defer time.AfterFunc(10*time.Second, cancel).Stop()
	lock, err := h.db.Beginx()
	require.NoError(t, err)
	defer func() { _ = lock.Rollback() }()
	_, err = lock.Exec(`SELECT 1 FROM worker_connections WHERE worker_id = 'worker' FOR UPDATE`)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Checks{Checks: &workerv1.CheckResults{Ready: true}}}))
	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{
		Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.Now()}}}))

	time.Sleep(300 * time.Millisecond)
	var released time.Time
	require.NoError(t, h.db.Get(&released, `SELECT now()`))
	require.NoError(t, lock.Rollback())
	m, err := stream.Recv()

	require.NoError(t, err)
	require.NotNil(t, m.GetHeartbeat(), "got %T", m.GetBody())
	assert.Less(t, m.GetHeartbeat().GetReceivedAt().AsTime(), released.Add(-100*time.Millisecond))
	assert.Greater(t, m.GetHeartbeat().GetSentAt().AsTime(), released.Add(-50*time.Millisecond), "it was handled once the lock was released")
}

// A worker that keeps sending heartbeats keeps its connection.
func TestHeartbeatsKeepTheConnection(t *testing.T) {
	h := start(t, "", heartbeat(100*time.Millisecond, 300*time.Millisecond))
	cert := h.register(t, "worker")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(hello("worker", 1)))
	_, err = stream.Recv()
	require.NoError(t, err)
	go func() {
		ticker := time.NewTicker(100 * time.Millisecond)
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

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, err := stream.Recv()
		require.NoError(t, err, "the connection stays open while the worker sends heartbeats")
	}
	assert.NotNil(t, h.lease(t, "worker").HeldBy)
}

type monitoredRow struct {
	Version     *string    `db:"version"`
	ClockOffset *float64   `db:"clock_offset_seconds"`
	Ready       bool       `db:"ready"`
	FailedCheck *string    `db:"failed_check"`
	RenewedAt   *time.Time `db:"renewed_at"`
}

func (h *harness) monitored(t testing.TB, workerID string) monitoredRow {
	t.Helper()
	var r monitoredRow
	require.NoError(t, h.db.Get(&r, `SELECT version, clock_offset_seconds, ready, failed_check, renewed_at
		FROM worker_connections WHERE tenant_id = 'default' AND worker_id = $1`, workerID))
	return r
}

// The worker's version and the clock offset it measured on an earlier
// connection are recorded from Hello; a CheckResults message after Welcome
// records its readiness and new clock offset on the worker's row.
func TestHelloAndCheckResultsRecordTheVersionReadinessAndClockOffset(t *testing.T) {
	h := start(t, "")
	cert := h.register(t, "worker")
	stream, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)
	first := hello("worker", 1)
	first.GetHello().Checks.ClockOffset = durationpb.New(1500 * time.Millisecond)
	require.NoError(t, stream.Send(first))
	_, err = stream.Recv()
	require.NoError(t, err)

	row := h.monitored(t, "worker")
	require.NotNil(t, row.Version)
	assert.Equal(t, "0.27.0", *row.Version)
	require.NotNil(t, row.ClockOffset)
	assert.InDelta(t, 1.5, *row.ClockOffset, 1e-9)
	assert.True(t, row.Ready)
	require.NotNil(t, row.RenewedAt)

	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Checks{Checks: &workerv1.CheckResults{
		Ready: false, FailedCheck: "clock", ClockOffset: durationpb.New(-11 * time.Second),
	}}}))

	require.Eventually(t, func() bool {
		r := h.monitored(t, "worker")
		return r.ClockOffset != nil && *r.ClockOffset == -11 && !r.Ready && r.FailedCheck != nil && *r.FailedCheck == "clock"
	}, 5*time.Second, 20*time.Millisecond)
}

// A check's problem quotes what a container of its Job printed, which may hold a
// zero byte, and Postgres stores none. The results are stored with � in its
// place: those of Hello, so the worker takes its lease, and those it reports
// after Welcome.
func TestACheckWhoseProblemHasAZeroByteIsStored(t *testing.T) {
	h := start(t, "")
	cert := h.register(t, "worker")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := h.dial(t, cert).Attempts(ctx)
	require.NoError(t, err)
	failed := func(problem string) *workerv1.CheckResults {
		return &workerv1.CheckResults{FailedCheck: "warehouse", Results: []*workerv1.CheckResult{{Check: "warehouse", Problem: problem}}}
	}
	storedProblems := func() []string {
		statuses, _, err := postgres.NewWorkerConnectionRepository(h.db).Statuses(ctx)
		if !assert.NoError(t, err) {
			return nil
		}
		var problems []string
		for _, s := range statuses {
			for _, c := range s.Checks {
				problems = append(problems, c.Problem)
			}
		}
		return problems
	}

	first := hello("worker", 1)
	first.GetHello().Checks = failed("its container check exited 1: bad value a\x00b")
	require.NoError(t, stream.Send(first))
	welcome, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, welcome.GetWelcome().GetAccepted(), "welcome: %v", welcome)
	assert.Equal(t, []string{"its container check exited 1: bad value a�b"}, storedProblems())

	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Checks{
		Checks: failed("its container check exited 1: \x00bad value c"),
	}}))
	assert.Eventually(t, func() bool {
		return slices.Equal(storedProblems(), []string{"its container check exited 1: �bad value c"})
	}, 5*time.Second, 20*time.Millisecond, "the reported checks were never stored")
}
