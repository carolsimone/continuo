package grpccarrier_test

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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/adapters/grpccarrier"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// fakeEC plays execution-controller's worker port on a real gRPC connection
// over mutual TLS: it signs every registration with its test certificate
// authority and welcomes every worker that shows a certificate. Its real
// counterpart is covered by execution-controller's workergrpc tests; a worker test
// cannot run execution-controller itself.
type fakeEC struct {
	workerv1.UnimplementedWorkerConnectionServer
	t      testing.TB
	ca     *x509.Certificate
	caKey  *ecdsa.PrivateKey
	caPEM  []byte
	addr   string
	server *grpc.Server

	mu              sync.Mutex
	registrations   []*workerv1.RegisterRequest
	hellos          []*workerv1.Hello
	beats           []*workerv1.Heartbeat
	unauthenticated int // Attempts calls left to answer UNAUTHENTICATED
	closeAfterHello bool
	stopsReading    bool // read nothing after Hello
	emptyWelcome    bool // answer Hello with a Welcome that holds no result
	epoch           uint64
	// welcomeBeat is the heartbeat Welcome carries; nil makes it one that
	// answers Hello at once.
	welcomeBeat *workerv1.Heartbeat
	// afterWelcome is what the fake sends right after Welcome, and renewals
	// the certificate requests it received.
	afterWelcome []*workerv1.ToWorker
	renewals     [][]byte
	checks       []*workerv1.CheckResults
	maximums     []*workerv1.MaxJobSizes
	progress     []*workerv1.Progress
	snapshotEnds int
	exits        []*workerv1.Exit
	delivered    []*workerv1.FileChunk
	// push carries messages the fake sends on the control stream after
	// afterWelcome, at the moment a test chooses.
	push chan *workerv1.ToWorker
	// fetchable are the inputs Fetch serves, by file id, each at version
	// "v1"; fetchGate, when set, is closed by a test to let Fetch send its
	// data.
	fetchable map[string][]byte
	fetchGate chan struct{}
	// outputs are the Output calls the fake took (output_test.go), and numbers the
	// Numbers calls (numbers_test.go).
	outputs fakeOutputs
	numbers fakeNumbers
}

// startFakeEC starts a fakeEC; each tune changes its TLS settings.
func startFakeEC(t testing.TB, tune ...func(*tls.Config)) *fakeEC {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "worker CA"}, IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	ca, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	f := &fakeEC{t: t, ca: ca, caKey: caKey, caPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	srvDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(2),
		Subject: pkix.Name{CommonName: "execution-controller"}, DNSNames: []string{"execution-controller"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}, ca, &srvKey.PublicKey, caKey)
	require.NoError(t, err)
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	tlsCfg := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{srvDER}, PrivateKey: srvKey}},
		ClientCAs:    pool, ClientAuth: tls.VerifyClientCertIfGiven, MinVersion: tls.VersionTLS13,
	}
	for _, f := range tune {
		f(tlsCfg)
	}
	creds := credentials.NewTLS(tlsCfg)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	f.addr = lis.Addr().String()
	f.server = grpc.NewServer(grpc.Creds(creds))
	workerv1.RegisterWorkerConnectionServer(f.server, f)
	go func() { _ = f.server.Serve(lis) }()
	t.Cleanup(f.server.Stop)
	return f
}

func (f *fakeEC) Register(_ context.Context, req *workerv1.RegisterRequest) (*workerv1.RegisterResponse, error) {
	f.mu.Lock()
	f.registrations = append(f.registrations, req)
	f.mu.Unlock()
	if req.GetToken() != "tok" {
		return &workerv1.RegisterResponse{Result: &workerv1.RegisterResponse_Refusal{Refusal: &workerv1.Refusal{Reason: "token_refused"}}}, nil
	}
	block, _ := pem.Decode(req.GetCertificateRequest())
	require.NotNil(f.t, block)
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	require.NoError(f.t, err)
	notAfter := time.Now().Add(24 * time.Hour).Truncate(time.Second)
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:   pkix.Name{CommonName: req.GetWorkerId(), Organization: []string{"default"}},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: notAfter,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, f.ca, csr.PublicKey, f.caKey)
	require.NoError(f.t, err)
	return &workerv1.RegisterResponse{Result: &workerv1.RegisterResponse_Registered{Registered: &workerv1.Registered{
		Certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), TenantId: "default", NotAfter: timestamppb.New(notAfter),
	}}}, nil
}

func (f *fakeEC) Attempts(s workerv1.WorkerConnection_AttemptsServer) error {
	p, _ := peer.FromContext(s.Context())
	info, _ := p.AuthInfo.(credentials.TLSInfo)
	f.mu.Lock()
	refuse := f.unauthenticated > 0
	if refuse {
		f.unauthenticated--
	}
	f.mu.Unlock()
	if len(info.State.VerifiedChains) == 0 || refuse {
		return status.Error(codes.Unauthenticated, "a worker certificate is required")
	}
	first, err := s.Recv()
	if err != nil {
		return nil
	}
	f.mu.Lock()
	f.hellos = append(f.hellos, first.GetHello())
	f.epoch++
	epoch, closeNow, empty, after, beat := f.epoch, f.closeAfterHello, f.emptyWelcome, f.afterWelcome, f.welcomeBeat
	f.mu.Unlock()
	if beat == nil {
		now := timestamppb.Now()
		beat = &workerv1.Heartbeat{SentAt: now, WorkerSentAt: first.GetHello().GetSentAt(), ReceivedAt: now}
	}
	if empty {
		_ = s.Send(&workerv1.ToWorker{Protocol: 1, Body: &workerv1.ToWorker_Welcome{Welcome: &workerv1.Welcome{}}})
		return nil
	}
	if err := s.Send(&workerv1.ToWorker{Protocol: 1, Body: &workerv1.ToWorker_Welcome{Welcome: &workerv1.Welcome{
		Result: &workerv1.Welcome_Accepted{Accepted: &workerv1.Accepted{Epoch: epoch, DoneUpTo: 5, Heartbeat: beat}}}}}); err != nil {
		return nil
	}
	if closeNow {
		return nil
	}
	if f.stopsReading {
		<-s.Context().Done()
		return nil
	}
	if f.push != nil {
		go func() {
			for m := range f.push {
				if s.Send(m) != nil {
					return
				}
			}
		}()
	}
	for _, m := range after {
		_ = s.Send(m)
	}
	for {
		m, err := s.Recv()
		if err != nil {
			return nil
		}
		f.mu.Lock()
		if hb := m.GetHeartbeat(); hb != nil {
			f.beats = append(f.beats, hb)
		}
		if r := m.GetRenew(); r != nil {
			f.renewals = append(f.renewals, r.GetCertificateRequest())
		}
		if c := m.GetChecks(); c != nil {
			f.checks = append(f.checks, c)
		}
		if most := m.GetMaxJobSizes(); most != nil {
			f.maximums = append(f.maximums, most)
		}
		if p := m.GetProgress(); p != nil {
			f.progress = append(f.progress, p)
		}
		if m.GetSnapshotDone() != nil {
			f.snapshotEnds++
		}
		if e := m.GetExit(); e != nil {
			f.exits = append(f.exits, e)
		}
		f.mu.Unlock()
	}
}

// workerCertificate is a worker certificate for key that f's certificate
// authority signs.
func workerCertificate(t *testing.T, f *fakeEC, key *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:   pkix.Name{CommonName: "worker", Organization: []string{"default"}},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, f.ca, &key.PublicKey, f.caKey)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func (f *fakeEC) counts() (registrations, hellos, heartbeats int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.registrations), len(f.hellos), len(f.beats)
}

type memoryStore struct {
	mu sync.Mutex
	id identity.Identity
}

func (m *memoryStore) Load(context.Context) (identity.Identity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.id, nil
}

func (m *memoryStore) Save(_ context.Context, id identity.Identity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id = id
	return nil
}

type registration struct{ ca []byte }

func (r registration) Load(context.Context) (ports.Registration, error) {
	return ports.Registration{Token: "tok", CA: r.ca}, nil
}

// runWorker runs the worker's connector against f until the test ends.
func runWorker(t *testing.T, f *fakeEC, store *memoryStore) {
	t.Helper()
	runWorkerThrough(t, f, grpccarrier.New(f.addr, "execution-controller", ""), store)
}

// runWorkerThrough runs the worker's connector against f, through carrier,
// until the test ends.
func runWorkerThrough(t *testing.T, f *fakeEC, carrier *grpccarrier.Carrier, store *memoryStore) {
	t.Helper()
	conn := connector.New(connector.Config{WorkerID: "worker", Version: "0.27.0", JobCapacity: 4,
		Heartbeat: 20 * time.Millisecond, Silence: time.Second},
		carrier, store, registration{ca: f.caPEM},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithSleep(func(ctx context.Context, d time.Duration) error {
			select {
			case <-time.After(10 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = conn.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

// A first start registers through Register with the token and a request for
// its own key, then connects with the certificate it got, says Hello and
// sends heartbeats.
func TestTheWorkerRegistersConnectsAndSendsHeartbeats(t *testing.T) {
	f := startFakeEC(t)
	store := &memoryStore{}
	runWorker(t, f, store)

	require.Eventually(t, func() bool { _, _, hb := f.counts(); return hb >= 3 }, 10*time.Second, 10*time.Millisecond)

	regs, hellos, _ := f.counts()
	assert.Equal(t, 1, regs)
	assert.Equal(t, 1, hellos)
	f.mu.Lock()
	h := f.hellos[0]
	f.mu.Unlock()
	assert.Equal(t, "worker", h.GetWorkerId())
	assert.Equal(t, "0.27.0", h.GetVersion())
	assert.Equal(t, []uint32{workerprotocol.ProtocolVersion}, h.GetProtocolVersions())
	assert.Equal(t, uint32(4), h.GetJobCapacity())
	stored, _ := store.Load(context.Background())
	need, why := stored.RegistrationNeeded(time.Now(), "worker")
	assert.False(t, need, why)
}

// A restarted worker, with the identity its earlier pod kept, connects
// without registering again.
func TestARestartedWorkerDoesNotRegisterAgain(t *testing.T) {
	f := startFakeEC(t)
	store := &memoryStore{}
	runOnce := func() {
		conn := connector.New(connector.Config{WorkerID: "worker", Heartbeat: 20 * time.Millisecond, Silence: time.Second},
			grpccarrier.New(f.addr, "execution-controller", ""), store, registration{ca: f.caPEM},
			slog.New(slog.NewTextHandler(io.Discard, nil)))
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { _ = conn.Run(ctx); close(done) }()
		before := func() int { _, h, _ := f.counts(); return h }()
		require.Eventually(t, func() bool { _, h, _ := f.counts(); return h > before }, 10*time.Second, 10*time.Millisecond)
		cancel()
		<-done
	}

	runOnce()
	runOnce()

	regs, hellos, _ := f.counts()
	assert.Equal(t, 1, regs, "the second pod reuses the identity the first kept")
	assert.Equal(t, 2, hellos)
}

// When execution-controller closes the stream, the worker connects again.
func TestTheWorkerReconnectsAfterTheStreamCloses(t *testing.T) {
	f := startFakeEC(t)
	f.closeAfterHello = true
	runWorker(t, f, &memoryStore{})

	require.Eventually(t, func() bool { _, h, _ := f.counts(); return h >= 3 }, 10*time.Second, 10*time.Millisecond)
	regs, _, _ := f.counts()
	assert.Equal(t, 1, regs)
	f.mu.Lock()
	assert.Equal(t, uint64(5), f.hellos[len(f.hellos)-1].GetDoneUpTo(), "a reconnect carries the saved \"done up to\"")
	f.mu.Unlock()
}

// A certificate execution-controller refuses makes the worker register again.
func TestARefusedCertificateMakesTheWorkerRegisterAgain(t *testing.T) {
	f := startFakeEC(t)
	f.unauthenticated = 1
	runWorker(t, f, &memoryStore{})

	require.Eventually(t, func() bool { _, h, _ := f.counts(); return h >= 1 }, 10*time.Second, 10*time.Millisecond)
	regs, _, _ := f.counts()
	assert.Equal(t, 2, regs)
}

// A Welcome that holds neither an acceptance nor a refusal is no acceptance:
// the carrier passes it on as a message the worker does not know.
func TestAWelcomeWithNoResultIsNoAcceptance(t *testing.T) {
	f := startFakeEC(t)
	f.emptyWelcome = true
	carrier := grpccarrier.New(f.addr, "execution-controller", "")
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	got, refusal, err := carrier.Register(ctx, f.caPEM, "worker", "tok", csr)
	require.NoError(t, err)
	require.Nil(t, refusal)

	stream, err := carrier.Open(ctx, f.caPEM, identity.Identity{Key: key, Certificate: got.Certificate})
	require.NoError(t, err)
	defer stream.Close()
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	m, err := stream.Recv()

	require.NoError(t, err)
	assert.Nil(t, m.Welcome)
	assert.Nil(t, m.Heartbeat)
}

// execution-controller refuses a certificate by ending the control stream
// UNAUTHENTICATED, which can reach the worker before its first message is
// sent: gRPC then answers that Send with io.EOF alone. The Send still says the
// certificate was refused, so the worker registers again instead of showing
// the same certificate.
func TestASendToAStreamThatRefusedTheCertificateSaysSo(t *testing.T) {
	f := startFakeEC(t)
	f.unauthenticated = 1
	stream, _ := openStream(t, f)
	hello := protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}

	var err error
	require.Eventually(t, func() bool { err = stream.Send(hello); return err != nil }, 10*time.Second, 10*time.Millisecond,
		"the stream execution-controller ended refuses a Send at last")

	assert.ErrorIs(t, err, ports.ErrCertificateRefused)
}

// Closing the stream ends a Send that blocks, here because execution-controller
// reads nothing after Hello, and closing it again does nothing: the connector
// closes a connection and waits for its last Send before it connects again.
func TestCloseEndsASendThatBlocks(t *testing.T) {
	f := startFakeEC(t)
	f.stopsReading = true
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)
	var sends atomic.Int64
	ended := make(chan error, 1)
	go func() {
		for {
			if err := stream.Send(protocol.Outgoing{Exit: &protocol.Exit{Record: attempt.Record{Attempt: "a-1", PlatformText: strings.Repeat("x", 8<<10)}}}); err != nil {
				ended <- err
				return
			}
			sends.Add(1)
		}
	}()
	require.Eventually(t, func() bool {
		before := sends.Load()
		time.Sleep(100 * time.Millisecond)
		return before > 0 && sends.Load() == before
	}, 5*time.Second, time.Millisecond, "a Send blocks once the connection holds all it can")

	stream.Close()

	select {
	case err := <-ended:
		assert.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the Send outlived its stream")
	}
	stream.Close()
}

// openStream registers a worker with the fake and opens a control stream
// with the certificate it got.
func openStream(t testing.TB, f *fakeEC) (ports.Stream, []byte) {
	t.Helper()
	carrier := grpccarrier.New(f.addr, "execution-controller", "")
	key, err := identity.NewKey()
	require.NoError(t, err)
	csr, err := identity.CertificateRequest(key, "worker")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	got, refusal, err := carrier.Register(ctx, f.caPEM, "worker", "tok", csr)
	require.NoError(t, err)
	require.Nil(t, refusal)
	stream, err := carrier.Open(ctx, f.caPEM, identity.Identity{Key: key, Certificate: got.Certificate})
	require.NoError(t, err)
	t.Cleanup(stream.Close)
	return stream, csr
}

// An intent, a Leave and a renewed or refused certificate reach the worker
// with every field, and the worker's certificate request reaches
// execution-controller.
func TestLeaseAndRenewalMessagesCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	notAfter := time.Now().Add(24 * time.Hour).Truncate(time.Second).UTC()
	f.afterWelcome = []*workerv1.ToWorker{
		{Protocol: 1, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{Number: 7, Epoch: 3}}},
		{Protocol: 1, Body: &workerv1.ToWorker_Leave{Leave: &workerv1.Leave{ReconnectAfter: durationpb.New(2 * time.Second), Reason: "shutdown"}}},
		{Protocol: 1, Body: &workerv1.ToWorker_Certificate{Certificate: &workerv1.Certificate{Result: &workerv1.Certificate_Issued{
			Issued: &workerv1.Registered{Certificate: []byte("pem"), TenantId: "default", NotAfter: timestamppb.New(notAfter)}}}}},
		{Protocol: 1, Body: &workerv1.ToWorker_Certificate{Certificate: &workerv1.Certificate{Result: &workerv1.Certificate_Refusal{
			Refusal: &workerv1.Refusal{Reason: "worker_removed", Message: "removed"}}}}},
	}
	stream, csr := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	welcome, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, welcome.Welcome)

	var got []protocol.Incoming
	for range 4 {
		m, err := stream.Recv()
		require.NoError(t, err)
		got = append(got, m)
	}
	require.NoError(t, stream.Send(protocol.Outgoing{Renew: &protocol.Renew{CertificateRequest: csr}}))

	assert.Equal(t, &protocol.Intent{Number: 7, Epoch: 3}, got[0].Intent)
	assert.Equal(t, &protocol.Leave{ReconnectAfter: 2 * time.Second, Reason: "shutdown"}, got[1].Leave)
	require.NotNil(t, got[2].Certificate)
	assert.Equal(t, &protocol.Registered{Certificate: []byte("pem"), TenantID: "default", NotAfter: notAfter}, got[2].Certificate.Issued)
	require.NotNil(t, got[3].Certificate)
	assert.Equal(t, &protocol.Refusal{Reason: "worker_removed", Message: "removed"}, got[3].Certificate.Refusal)
	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.renewals) == 1
	}, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	assert.Equal(t, csr, f.renewals[0])
	f.mu.Unlock()
}

// The clock offset reaches execution-controller in Hello, unset while the
// worker has measured none, and in a check results message after Welcome.
func TestTheClockOffsetCrossesTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion},
		CheckResults: protocol.CheckResults{Ready: true, ClockOffset: -1500 * time.Millisecond, ClockOffsetKnown: true}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	require.NoError(t, stream.Send(protocol.Outgoing{Checks: &protocol.CheckResults{Ready: false, FailedCheck: "clock",
		ClockOffset: 12 * time.Second, ClockOffsetKnown: true}}))
	require.NoError(t, stream.Send(protocol.Outgoing{Checks: &protocol.CheckResults{Ready: true}}))

	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.checks) == 2
	}, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	hello := f.hellos[0].GetChecks()
	assert.True(t, hello.GetReady())
	assert.Equal(t, -1500*time.Millisecond, hello.GetClockOffset().AsDuration())
	assert.False(t, f.checks[0].GetReady())
	assert.Equal(t, "clock", f.checks[0].GetFailedCheck())
	assert.Equal(t, 12*time.Second, f.checks[0].GetClockOffset().AsDuration())
	assert.Nil(t, f.checks[1].GetClockOffset(), "an offset not measured yet is unset")
}

// The times the worker measures its clock with cross the carrier: Hello and
// the worker's heartbeats say when they left the worker, and each heartbeat of
// execution-controller, the first in Welcome, says when the worker's message
// it answers left, when that arrived and when the heartbeat itself left. A
// time execution-controller left out is read as none, not as one of 1970.
func TestTheTimesOfHelloAndHeartbeatsCrossTheCarrier(t *testing.T) {
	at := func(ms int) time.Time { return time.Date(2026, 12, 23, 10, 0, 0, ms*int(time.Millisecond), time.UTC) }
	beat := func(hb *workerv1.Heartbeat) *workerv1.ToWorker {
		return &workerv1.ToWorker{Protocol: 1, Body: &workerv1.ToWorker_Heartbeat{Heartbeat: hb}}
	}
	f := startFakeEC(t)
	f.welcomeBeat = &workerv1.Heartbeat{WorkerSentAt: timestamppb.New(at(1)), ReceivedAt: timestamppb.New(at(2)), SentAt: timestamppb.New(at(3))}
	f.afterWelcome = []*workerv1.ToWorker{
		beat(&workerv1.Heartbeat{WorkerSentAt: timestamppb.New(at(4)), ReceivedAt: timestamppb.New(at(5)), SentAt: timestamppb.New(at(6))}),
		beat(&workerv1.Heartbeat{SentAt: timestamppb.New(at(7))}),
	}
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker",
		ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}, SentAt: at(0)}}))
	require.NoError(t, stream.Send(protocol.Outgoing{Heartbeat: &protocol.Heartbeat{SentAt: at(8), KubernetesAnswers: true}}))

	welcome, err := stream.Recv()
	require.NoError(t, err)
	require.NotNil(t, welcome.Welcome)
	assert.Equal(t, protocol.Heartbeat{WorkerSentAt: at(1), ReceivedAt: at(2), SentAt: at(3)}, welcome.Welcome.Heartbeat)
	second, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, &protocol.Heartbeat{WorkerSentAt: at(4), ReceivedAt: at(5), SentAt: at(6)}, second.Heartbeat)
	third, err := stream.Recv()
	require.NoError(t, err)
	assert.Equal(t, &protocol.Heartbeat{SentAt: at(7)}, third.Heartbeat)

	require.Eventually(t, func() bool { _, _, beats := f.counts(); return beats == 1 }, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	assert.Equal(t, at(0), f.hellos[0].GetSentAt().AsTime())
	assert.Equal(t, at(8), f.beats[0].GetSentAt().AsTime())
	assert.Nil(t, f.beats[0].GetWorkerSentAt(), "the worker's own heartbeat answers nothing")
}

// The last result of each check reaches execution-controller with every
// field, its time unset while it has not run; RunChecks reaches the worker.
func TestCheckResultsAndRunChecksCrossTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	f.afterWelcome = []*workerv1.ToWorker{{Protocol: 1, Body: &workerv1.ToWorker_RunChecks{RunChecks: &workerv1.RunChecks{}}}}
	stream, _ := openStream(t, f)
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	results := []checks.Result{
		{Check: pkgmodel.WorkerCheckKubernetesPermissions, Passed: true, CheckedAt: at},
		{Check: pkgmodel.WorkerCheckWarehouse, Problem: "the login of sales (warehouse) cannot reach the warehouse", CheckedAt: at, Running: true},
		{Check: pkgmodel.WorkerCheckQuota, Problem: checks.NotCheckedYet},
		checks.NetworkPolicyOff(),
	}
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion},
		CheckResults: protocol.CheckResults{FailedCheck: "warehouse", Results: results}}}))
	_, err := stream.Recv()
	require.NoError(t, err)
	in, err := stream.Recv()
	require.NoError(t, err)
	assert.True(t, in.RunChecks)

	f.mu.Lock()
	defer f.mu.Unlock()
	got := f.hellos[0].GetChecks().GetResults()
	require.Len(t, got, 4)
	assert.Equal(t, []any{"kubernetes_permissions", true, "", at, false, false},
		[]any{got[0].GetCheck(), got[0].GetPassed(), got[0].GetProblem(), got[0].GetCheckedAt().AsTime(), got[0].GetRunning(), got[0].GetOff()})
	assert.Equal(t, []any{"warehouse", false, "the login of sales (warehouse) cannot reach the warehouse", true},
		[]any{got[1].GetCheck(), got[1].GetPassed(), got[1].GetProblem(), got[1].GetRunning()})
	assert.Nil(t, got[2].GetCheckedAt(), "a check that has not run has no time")
	assert.Equal(t, []any{"network_policy", false, checks.NetworkPolicyOff().Problem, true},
		[]any{got[3].GetCheck(), got[3].GetPassed(), got[3].GetProblem(), got[3].GetOff()}, "a check that is off says so, with its reason")
}

// The maximum Job size reaches execution-controller in Hello, unset while the
// worker cannot tell it, and in a message of its own after Welcome.
func TestTheMaximumJobSizeCrossesTheCarrier(t *testing.T) {
	most := func(ml int64) *pkgmodel.MaxJobSizes {
		return &pkgmodel.MaxJobSizes{Default: pkgmodel.JobAmounts{CPUMillicores: 4000, MemoryBytes: 8 << 30},
			Projects: map[string]pkgmodel.JobAmounts{"ml": {MemoryBytes: ml}}}
	}
	f := startFakeEC(t)
	for _, told := range []*pkgmodel.MaxJobSizes{most(32 << 30), nil} {
		stream, _ := openStream(t, f)
		require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker",
			ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}, MaxJobSizes: told}}))
		_, err := stream.Recv()
		require.NoError(t, err)
		require.NoError(t, stream.Send(protocol.Outgoing{MaxJobSizes: most(64 << 30)}))
	}

	require.Eventually(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.maximums) == 2
	}, 10*time.Second, 10*time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	hello := f.hellos[0].GetMaxJobSizes()
	assert.Equal(t, []int64{4000, 8 << 30, 32 << 30, 0}, []int64{hello.GetDefault().GetCpuMillicores(), hello.GetDefault().GetMemoryBytes(),
		hello.GetProjects()["ml"].GetMemoryBytes(), hello.GetProjects()["ml"].GetCpuMillicores()})
	assert.Nil(t, f.hellos[1].GetMaxJobSizes(), "a worker that cannot tell its maximum tells none")
	assert.Equal(t, int64(64<<30), f.maximums[0].GetProjects()["ml"].GetMemoryBytes())
}
