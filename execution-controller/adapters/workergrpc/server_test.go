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
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const token = "standing-token"

// harness is execution-controller's worker port, served on a real gRPC
// connection over TLS, with its leases in Postgres.
type harness struct {
	db       *sqlx.DB
	addr     string
	caPool   *x509.CertPool
	instance string
}

func newCA(t *testing.T) (*x509.Certificate, *ecdsa.PrivateKey, []byte, []byte) {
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

func serverCert(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey) ([]byte, []byte) {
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

func start(t *testing.T, version string, opts ...workergrpc.Option) *harness {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	ca, caKey, caPEM, caKeyPEM := newCA(t)
	certPEM, keyPEM := serverCert(t, ca, caKey)
	authority, err := pki.LoadAuthority(caPEM, caKeyPEM)
	require.NoError(t, err)
	tlsCfg, err := pki.ServerTLS(certPEM, keyPEM, caPEM)
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sessions := workerconn.NewSessions(postgres.NewWorkerConnectionRepository(db), domain.NewJudge(version, 1), "ec-test", logger)
	registrar := workerconn.NewRegistrar(pki.NewStandingToken(token, "default"), authority, time.Hour)
	srv, err := workergrpc.NewServer("127.0.0.1:0", tlsCfg, registrar, sessions, logger, opts...)
	require.NoError(t, err)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	_, port, err := net.SplitHostPort(srv.Addr())
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return &harness{db: db, addr: "127.0.0.1:" + port, caPool: pool, instance: "ec-test"}
}

// dial opens a connection that trusts the worker certificate authority and
// shows cert when it is set.
func (h *harness) dial(t *testing.T, cert *tls.Certificate) workerv1.WorkerConnectionClient {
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

// register makes a key, registers the worker with it and returns the key
// pair the worker then shows.
func (h *harness) register(t *testing.T, workerID string) *tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)
	resp, err := h.dial(t, nil).Register(context.Background(), &workerv1.RegisterRequest{
		WorkerId: workerID, Token: token,
		CertificateRequest: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER}),
	})
	require.NoError(t, err)
	reg := resp.GetRegistered()
	require.NotNil(t, reg, "registration refused: %v", resp.GetRefusal())
	assert.Equal(t, "default", reg.GetTenantId())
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

func (h *harness) lease(t *testing.T, workerID string) leaseRow {
	t.Helper()
	var r leaseRow
	require.NoError(t, h.db.Get(&r, `SELECT held_by_instance, epoch, valid_until, disconnected_since, from_address
		FROM worker_connections WHERE tenant_id = 'default' AND worker_id = $1`, workerID))
	return r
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

// A worker of a protocol execution-controller does not speak is refused,
// with the version to upgrade to, and takes no lease.
func TestAWorkerOfAnUnsupportedProtocolIsRefusedNamingTheVersion(t *testing.T) {
	h := start(t, "0.27.0")
	cert := h.register(t, "worker")
	stream, err := h.dial(t, cert).Attempts(context.Background())
	require.NoError(t, err)

	require.NoError(t, stream.Send(hello("worker", 2)))
	welcome, err := stream.Recv()

	require.NoError(t, err)
	refusal := welcome.GetWelcome().GetRefusal()
	require.NotNil(t, refusal)
	assert.Equal(t, string(model.WorkerConnectionRefusalProtocolUnsupported), refusal.GetReason())
	assert.Equal(t, "0.27.0", refusal.GetUpgradeTo())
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
}

// execution-controller sends heartbeats that carry the database's clock, and
// closes a connection that stays silent for three heartbeat intervals.
func TestHeartbeatsCarryTheDatabaseClockAndSilenceClosesTheConnection(t *testing.T) {
	h := start(t, "", workergrpc.WithHeartbeat(100*time.Millisecond, 300*time.Millisecond))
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
}

// A worker that keeps sending heartbeats keeps its connection.
func TestHeartbeatsKeepTheConnection(t *testing.T) {
	h := start(t, "", workergrpc.WithHeartbeat(100*time.Millisecond, 300*time.Millisecond))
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
