package connector_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/identity"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/policytest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memoryStore is an IdentityStore in memory.
type memoryStore struct {
	mu    sync.Mutex
	id    identity.Identity
	saves int
}

func (m *memoryStore) Load(context.Context) (identity.Identity, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.id, nil
}

func (m *memoryStore) Save(_ context.Context, id identity.Identity) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.id, m.saves = id, m.saves+1
	return nil
}

type staticRegistration struct{}

func (staticRegistration) Load(context.Context) (ports.Registration, error) {
	return ports.Registration{Token: "tok", CA: []byte("ca")}, nil
}

// fakeStream plays one control stream from execution-controller's side: it
// answers Hello with welcome, then delivers what the test pushes. Its real
// counterpart, grpccarrier's stream, is covered by grpccarrier's tests against a fake
// execution-controller and by execution-controller's workergrpc tests; a worker test
// cannot run execution-controller itself.
type fakeStream struct {
	// stuck makes every heartbeat's Send block until the stream closes, as
	// when execution-controller stops reading.
	stuck bool
	// stuckOnSnapshot makes every message of the worker's snapshot block
	// until the stream closes.
	stuckOnSnapshot bool
	// holdSnapshotEnd, when set, makes the Send of the end of the worker's
	// snapshot block until a test closes it or the stream closes.
	holdSnapshotEnd chan struct{}
	// closeTakes is how long a Send that blocks until the stream closes still
	// takes to return then, and sending is true while a Send is under way.
	closeTakes time.Duration
	sending    atomic.Bool
	// beforeWelcome is what the stream delivers after Hello, ahead of
	// Welcome.
	beforeWelcome []protocol.Incoming
	// onClose, when set, runs once when the worker closes the stream.
	onClose  func()
	welcome  protocol.Welcome
	sent     chan protocol.Outgoing
	incoming chan protocol.Incoming
	closed   chan struct{}
	once     sync.Once
	// files holds every file delivered on the stream, by attempt.
	filesMu sync.Mutex
	files   map[string]string
	// reads holds every answer to a ReadLog, by request: the attempt, then
	// the log or the problem.
	reads map[string]string
}

// Deliver stores the file and answers the location logs/<attempt>.log.
func (s *fakeStream) Deliver(_ context.Context, attempt, _, _ string, body io.Reader, _ []stamp.Made) (string, string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", "", err
	}
	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	if s.files == nil {
		s.files = map[string]string{}
	}
	s.files[attempt] = string(data)
	return "logs/" + attempt + ".log", "", nil
}

// AnswerRead keeps the answer to a ReadLog by its request.
func (s *fakeStream) AnswerRead(_ context.Context, attempt, request string, body io.Reader, problem string) (string, error) {
	data, err := io.ReadAll(body)
	if err != nil {
		return "", err
	}
	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	if s.reads == nil {
		s.reads = map[string]string{}
	}
	s.reads[request] = attempt + ": " + string(data) + problem
	return "", nil
}

// read returns the answer to the ReadLog of the request.
func (s *fakeStream) read(request string) (string, bool) {
	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	a, ok := s.reads[request]
	return a, ok
}

// Fetch answers that no file is stored for the input.
func (s *fakeStream) Fetch(context.Context, string, string, string) (ports.Fetched, error) {
	return ports.Fetched{Absent: true}, nil
}

// Output opens a call that keeps what it is sent as the output of the
// attempt's container, answering that nothing is held yet.
func (s *fakeStream) Output(_ context.Context, attempt, container string, _ time.Time) (ports.OutputCall, ports.OutputOpened, error) {
	return &fakeOutputCall{s: s, key: attempt + "/" + container}, ports.OutputOpened{}, nil
}

type fakeOutputCall struct {
	s   *fakeStream
	key string
}

func (c *fakeOutputCall) Send(_ uint64, data []byte) error {
	c.s.filesMu.Lock()
	defer c.s.filesMu.Unlock()
	if c.s.files == nil {
		c.s.files = map[string]string{}
	}
	c.s.files[c.key] += string(data)
	return nil
}

func (c *fakeOutputCall) End(protocol.OutputEnd) error { return nil }
func (c *fakeOutputCall) Close()                       {}

// Numbers opens a call that keeps the stages it is told as the numbers of the
// attempt.
func (s *fakeStream) Numbers(_ context.Context, attempt string) (ports.NumbersCall, string, error) {
	return &fakeNumbersCall{fakeOutputCall{s: s, key: attempt + "/numbers"}}, "", nil
}

type fakeNumbersCall struct{ fakeOutputCall }

func (c *fakeNumbersCall) Send(numbers pkgmodel.LiveNumbers) error {
	return c.fakeOutputCall.Send(0, []byte(numbers.Stage))
}

func (s *fakeStream) delivered(attempt string) string {
	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	return s.files[attempt]
}

func newFakeStream(w protocol.Welcome) *fakeStream {
	return &fakeStream{welcome: w, sent: make(chan protocol.Outgoing, 100), incoming: make(chan protocol.Incoming, 10), closed: make(chan struct{})}
}

func (s *fakeStream) Send(m protocol.Outgoing) error {
	s.sending.Store(true)
	defer s.sending.Store(false)
	select {
	case <-s.closed:
		return io.EOF
	default:
	}
	if (s.stuck && m.Heartbeat != nil) || (s.stuckOnSnapshot && (m.SnapshotDone != nil || m.Progress != nil && m.Progress.Snapshot)) {
		<-s.closed
		time.Sleep(s.closeTakes)
		return io.EOF
	}
	if s.holdSnapshotEnd != nil && m.SnapshotDone != nil {
		select {
		case <-s.holdSnapshotEnd:
		case <-s.closed:
			return io.EOF
		}
	}
	// The answer to Hello is on its way before the test sees the Hello, so
	// what a test sends once it has seen it always comes after Welcome.
	if m.Hello != nil {
		for _, early := range s.beforeWelcome {
			s.incoming <- early
		}
		w := s.welcome
		s.incoming <- protocol.Incoming{Welcome: &w}
	}
	select {
	case s.sent <- m:
		return nil
	case <-s.closed:
		return io.EOF
	}
}

func (s *fakeStream) Recv() (protocol.Incoming, error) {
	select {
	case m := <-s.incoming:
		return m, nil
	case <-s.closed:
		return protocol.Incoming{}, io.EOF
	}
}

func (s *fakeStream) Close() {
	s.once.Do(func() {
		if s.onClose != nil {
			s.onClose()
		}
		close(s.closed)
	})
}

// fakeCarrier signs whatever it is asked to and hands out the streams the
// test queued, one per Open.
type fakeCarrier struct {
	mu          sync.Mutex
	registers   int
	registerErr *protocol.Refusal
	// registerHangs makes Register answer nothing until its context ends.
	registerHangs bool
	streams       chan *fakeStream
	openErrs      []error
	shown         [][]byte
	// onOpen, when set, runs at the start of every Open.
	onOpen func()
	// certificates, when set, are the certificates the registrations answer
	// with, in order, in place of a made-up one.
	certificates [][]byte
}

func (c *fakeCarrier) Register(ctx context.Context, ca []byte, workerID, token string, csr []byte) (protocol.Registered, *protocol.Refusal, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.registers++
	if c.registerHangs {
		<-ctx.Done()
		return protocol.Registered{}, nil, ctx.Err()
	}
	if c.registerErr != nil {
		return protocol.Registered{}, c.registerErr, nil
	}
	if len(c.certificates) >= c.registers {
		return protocol.Registered{Certificate: c.certificates[c.registers-1], TenantID: "default"}, nil, nil
	}
	return protocol.Registered{Certificate: []byte(fmt.Sprintf("cert-%d", c.registers)), TenantID: "default"}, nil, nil
}

func (c *fakeCarrier) Open(ctx context.Context, _ []byte, id identity.Identity) (ports.Stream, error) {
	if c.onOpen != nil {
		c.onOpen()
	}
	c.mu.Lock()
	c.shown = append(c.shown, id.Certificate)
	if len(c.openErrs) > 0 {
		err := c.openErrs[0]
		c.openErrs = c.openErrs[1:]
		c.mu.Unlock()
		return nil, err
	}
	c.mu.Unlock()
	select {
	case s := <-c.streams:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *fakeCarrier) registerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.registers
}

// harness runs a Connector against the fake carrier, recording each wait
// before a reconnect instead of sleeping.
type harness struct {
	carrier *fakeCarrier
	store   *memoryStore
	delays  chan time.Duration
	conn    *connector.Connector
}

func newHarness(t *testing.T, store *memoryStore, needs func(identity.Identity) (bool, string)) *harness {
	t.Helper()
	return newHarnessLogging(t, store, needs, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func newHarnessLogging(t *testing.T, store *memoryStore, needs func(identity.Identity) (bool, string), logger *slog.Logger, opts ...connector.Option) *harness {
	t.Helper()
	return newHarnessWaiting(t, 10*time.Second, store, needs, logger, opts...)
}

// shortSilence is the silence limit of a test that waits until the worker
// reaches it. Every other test has a limit longer than it waits for anything,
// so a machine that holds the test up never makes the worker close the stream.
const shortSilence = 200 * time.Millisecond

// newHarnessWaiting is newHarnessLogging with silence as the time the worker
// waits for any message before it closes the stream.
func newHarnessWaiting(t *testing.T, silence time.Duration, store *memoryStore, needs func(identity.Identity) (bool, string), logger *slog.Logger, opts ...connector.Option) *harness {
	t.Helper()
	h := &harness{carrier: &fakeCarrier{streams: make(chan *fakeStream, 10)}, store: store, delays: make(chan time.Duration, 100)}
	// The worker holds a policy file that reads, unless opts give another.
	file := policytest.NewFake("ConfigMap continuo-worker-policy, key policy.yaml")
	read, err := policy.New(nil)
	require.NoError(t, err)
	file.Hold(read)
	base := []connector.Option{
		connector.WithPolicy(file),
		connector.WithRandom(func() float64 { return 0 }),
		connector.WithSleep(func(ctx context.Context, d time.Duration) error {
			h.delays <- d
			return ctx.Err()
		}),
	}
	// A nil needs keeps the connector's own check of the identity.
	if needs != nil {
		base = append(base, connector.WithRegistrationCheck(needs))
	}
	opts = append(base, opts...)
	h.conn = connector.New(connector.Config{
		WorkerID: "worker", Version: "0.27.0", JobCapacity: 8,
		Heartbeat: 20 * time.Millisecond, Silence: silence,
	}, h.carrier, store, staticRegistration{}, logger, opts...)
	return h
}

func run(t *testing.T, h *harness) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = h.conn.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the connector went on after its context ended")
		}
	})
	return cancel
}

// heartbeat is a heartbeat of an execution-controller whose database clock the
// worker's clock is ahead of by ahead, over a network that takes no time: it
// answers a message the worker sent this moment.
func heartbeat(ahead time.Duration) protocol.Heartbeat {
	now := time.Now()
	return protocol.Heartbeat{WorkerSentAt: now, ReceivedAt: now.Add(-ahead), SentAt: now.Add(-ahead)}
}

// beat is heartbeat as the message that carries it.
func beat(ahead time.Duration) protocol.Incoming {
	hb := heartbeat(ahead)
	return protocol.Incoming{Heartbeat: &hb}
}

// validUnlessEmpty treats every stored certificate as valid.
func validUnlessEmpty(id identity.Identity) (bool, string) {
	if len(id.Certificate) == 0 {
		return true, "no certificate"
	}
	return false, ""
}

func recvHello(t *testing.T, s *fakeStream) protocol.Hello {
	t.Helper()
	select {
	case m := <-s.sent:
		require.NotNil(t, m.Hello, "the first message is Hello")
		return *m.Hello
	case <-time.After(5 * time.Second):
		t.Fatal("no Hello")
	}
	return protocol.Hello{}
}

// recvHeartbeat expects the next message the worker sends on s to be a
// heartbeat, once the end of its snapshot went by.
func recvHeartbeat(t *testing.T, s *fakeStream) protocol.Heartbeat {
	t.Helper()
	select {
	case m := <-s.sent:
		if m.SnapshotDone != nil {
			return recvHeartbeat(t, s)
		}
		require.NotNil(t, m.Heartbeat)
		return *m.Heartbeat
	case <-time.After(5 * time.Second):
		t.Fatal("no heartbeat")
	}
	return protocol.Heartbeat{}
}

// A first start makes a key, registers once and keeps the identity; its
// Hello names the worker, its version, protocol and recipe versions, Job
// capacity and "done up to", and lists no attempt.
func TestAFirstStartRegistersOnceAndSaysHello(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 3, DoneUpTo: 9})
	h.carrier.streams <- s
	run(t, h)

	hello := recvHello(t, s)

	// TestHelloAndHeartbeatsSayWhenTheyLeftTheWorker checks the time.
	hello.SentAt = time.Time{}
	assert.Equal(t, protocol.Hello{WorkerID: "worker", Version: "0.27.0", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion},
		RecipeVersions: []uint32{workerprotocol.RecipeVersion}, JobCapacity: 8, CheckResults: protocol.CheckResults{Ready: true, Results: []checks.Result{
			checks.Pass(pkgmodel.WorkerCheckPause, time.Time{}), checks.Pass(pkgmodel.WorkerCheckLogBucket, time.Time{}), checks.Pass(pkgmodel.WorkerCheckFileFolder, time.Time{}),
			checks.Pass(pkgmodel.WorkerCheckPolicyFile, time.Time{}), checks.Pass(pkgmodel.WorkerCheckMaxJobSize, time.Time{}),
			checks.Pass(pkgmodel.WorkerCheckClock, time.Time{}),
			checks.Pass(pkgmodel.WorkerCheckNodeTelemetry, time.Time{})}}}, hello)
	assert.Equal(t, 1, h.carrier.registerCount())
	stored, _ := h.store.Load(context.Background())
	assert.NotEmpty(t, stored.Key)
	assert.Equal(t, []byte("cert-1"), stored.Certificate)
}

// A restarted worker finds its identity in the store and connects without
// registering again.
func TestARestartedWorkerKeepsItsIdentity(t *testing.T) {
	key, err := identity.NewKey()
	require.NoError(t, err)
	store := &memoryStore{id: identity.Identity{Key: key, Certificate: []byte("cert-earlier")}}
	h := newHarness(t, store, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	recvHello(t, s)

	assert.Zero(t, h.carrier.registerCount())
	assert.Equal(t, [][]byte{[]byte("cert-earlier")}, h.carrier.shown)
}

// A registration that gets no answer is given up after the silence limit,
// and the worker tries again after its reconnect wait.
func TestARegistrationWithNoAnswerIsGivenUp(t *testing.T) {
	// The wait before the next try reads how many registrations were sent,
	// then holds the connector until the test ends, so no second try can
	// race the count.
	registered := make(chan int, 1)
	var h *harness
	h = newHarnessWaiting(t, shortSilence, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithSleep(func(ctx context.Context, _ time.Duration) error {
			registered <- h.carrier.registerCount()
			<-ctx.Done()
			return ctx.Err()
		}))
	h.carrier.registerHangs = true
	run(t, h)

	select {
	case n := <-registered:
		assert.Equal(t, 1, n, "the connector waits before it registers again")
	case <-time.After(5 * time.Second):
		t.Fatal("the connector never gave up the registration")
	}
}

// After a connection that was welcomed closes, the worker connects again
// after 1 second (with its random part), and carries the "done up to" it
// was welcomed with.
func TestAClosedConnectionReconnectsAfterTheFirstStep(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	first := newFakeStream(protocol.Welcome{Epoch: 1, DoneUpTo: 9})
	h.carrier.streams <- first
	run(t, h)
	recvHello(t, first)
	recvHeartbeat(t, first) // sent only once Welcome is in

	second := newFakeStream(protocol.Welcome{Epoch: 2, DoneUpTo: 9})
	h.carrier.streams <- second
	first.Close()

	assert.Equal(t, 500*time.Millisecond, <-h.delays, "the first reconnect waits half of 1 second at the least")
	assert.Equal(t, uint64(9), recvHello(t, second).DoneUpTo)
}

// Connections that fail in a row wait twice as long each time.
func TestFailedConnectionsBackOff(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	h.carrier.openErrs = []error{errors.New("refused"), errors.New("refused"), errors.New("refused")}
	run(t, h)

	got := []time.Duration{<-h.delays, <-h.delays, <-h.delays}

	assert.Equal(t, []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}, got)
}

// A refused Hello is not a connection that held: the next wait doubles.
func TestARefusedHelloBacksOff(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	for range 2 {
		h.carrier.streams <- newFakeStream(protocol.Welcome{Refusal: &protocol.Refusal{Reason: "version_unsupported", UpgradeTo: "0.28.0"}})
	}
	run(t, h)

	assert.Equal(t, []time.Duration{500 * time.Millisecond, time.Second}, []time.Duration{<-h.delays, <-h.delays})
}

// When execution-controller refuses the worker's certificate (the
// certificate authority changed, or it expired), the worker registers again
// before its next connection.
func TestARefusedCertificateRegistersAgain(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	h.carrier.openErrs = []error{fmt.Errorf("handshake: %w", ports.ErrCertificateRefused)}
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)

	recvHello(t, s)

	assert.Equal(t, 2, h.carrier.registerCount())
	assert.Equal(t, [][]byte{[]byte("cert-1"), []byte("cert-2")}, h.carrier.shown)
}

// A worker that sends Hello sends a heartbeat every interval after Welcome,
// and closes a stream on which execution-controller stays silent.
func TestHeartbeatsAndSilence(t *testing.T) {
	h := newHarnessWaiting(t, shortSilence, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	beats := 0
	deadline := time.After(5 * time.Second)
	for beats < 3 {
		select {
		case m := <-s.sent:
			if m.SnapshotDone != nil {
				continue
			}
			require.NotNil(t, m.Heartbeat)
			beats++
		case <-deadline:
			t.Fatal("no heartbeats")
		}
	}
	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker kept a silent stream open")
	}
}

// The worker measures its clock offset with execution-controller's
// heartbeats, which carry the database's time, and warns once when it is more
// than 10 seconds off.
func TestAClockOffFromTheHeartbeatIsWarnedAbout(t *testing.T) {
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(logs, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- beat(-2 * time.Second)
	s.incoming <- beat(-42 * time.Second)
	s.incoming <- beat(-43 * time.Second)

	require.Eventually(t, func() bool { return strings.Contains(logs.String(), "clock is off") }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	out := logs.String()
	assert.Equal(t, 1, strings.Count(out, "clock is off"), "a clock that stays off is warned about once")
	assert.Regexp(t, `offset=-4[12]\.`, out, "the worker's clock minus the database's")
}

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

// An execution-controller that stops reading blocks the worker's heartbeat
// Send; the silence limit still closes the stream.
func TestSilenceClosesAStreamWhoseSendIsStuck(t *testing.T) {
	h := newHarnessWaiting(t, shortSilence, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	s.stuck = true
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked heartbeat Send kept the stream open past the silence limit")
	}
}

// nextChecks returns the next check results the worker sends on s, skipping
// its heartbeats, and fails when none comes within wait.
func nextChecks(t *testing.T, s *fakeStream, wait time.Duration) *protocol.CheckResults {
	t.Helper()
	deadline := time.After(wait)
	for {
		select {
		case m := <-s.sent:
			if m.Checks != nil {
				return m.Checks
			}
		case <-deadline:
			return nil
		}
	}
}

// The worker reports its clock offset (its clock minus execution-controller's
// database clock) after Welcome, once it has measured it from a heartbeat,
// and again when it moves by a second or more; its next Hello carries the
// last offset it measured.
func TestTheClockOffsetIsReportedAndCarriedIntoTheNextHello(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	first := recvHello(t, s)
	assert.False(t, first.ClockOffsetKnown, "a first connection has measured no offset")

	s.incoming <- beat(-2 * time.Second)
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c, "the first measured offset is reported")
	assert.True(t, c.Ready)
	assert.True(t, c.ClockOffsetKnown)
	assert.InDelta(t, -2.0, c.ClockOffset.Seconds(), 0.2, "the worker's clock is behind the database's")

	s.incoming <- beat(-2300 * time.Millisecond)
	assert.Nil(t, nextChecks(t, s, 100*time.Millisecond), "a move under a second is not reported")

	s.incoming <- beat(5 * time.Second)
	c = nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c)
	assert.InDelta(t, 5.0, c.ClockOffset.Seconds(), 0.2)

	next := newFakeStream(protocol.Welcome{Epoch: 2})
	h.carrier.streams <- next
	s.Close()
	again := recvHello(t, next)
	assert.True(t, again.ClockOffsetKnown)
	assert.InDelta(t, 5.0, again.ClockOffset.Seconds(), 0.2)
	assert.Nil(t, nextChecks(t, next, 100*time.Millisecond), "an offset its Hello already carried is not reported again")
}

// While the worker's clock is more than 10 seconds off the database's, the
// worker reports itself not ready, naming the clock check and the offset, and
// its next Hello says so too; once the clock is back within 10 seconds it is
// ready again.
func TestAClockOffMakesTheWorkerNotReady(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- beat(15 * time.Second)
	c := nextChecks(t, s, 5*time.Second)
	require.NotNil(t, c)
	assert.False(t, c.Ready)
	assert.Equal(t, "clock", c.FailedCheck)
	assert.InDelta(t, 15.0, c.ClockOffset.Seconds(), 0.2)

	next := newFakeStream(protocol.Welcome{Epoch: 2})
	h.carrier.streams <- next
	s.Close()
	again := recvHello(t, next)
	assert.False(t, again.Ready, "the next Hello says the worker is not ready")
	assert.Equal(t, "clock", again.FailedCheck)

	next.incoming <- beat(5 * time.Second)
	c = nextChecks(t, next, 5*time.Second)
	require.NotNil(t, c)
	assert.True(t, c.Ready, "5 seconds off, the worker is ready")
	assert.Empty(t, c.FailedCheck)
}

// A gauge the connector shares with the attempt owner holds the offset of the
// last heartbeat, so the owner refuses a Run while the clock is off.
func TestTheConnectorNotesEachHeartbeatOnTheSharedClock(t *testing.T) {
	var gauge clock.Gauge
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithClock(&gauge))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- beat(15 * time.Second)

	require.Eventually(t, func() bool { return gauge.Read().Off() }, 5*time.Second, 10*time.Millisecond)
	assert.InDelta(t, 15.0, gauge.Read().Offset.Seconds(), 0.2)
}

// Hello and every heartbeat say when they left the worker, not when they were
// queued: a time spent in the send queue would count as the network's delay.
// Here the Send of the worker's snapshot takes 100 ms, in which its heartbeats
// queue up behind it.
func TestHelloAndHeartbeatsSayWhenTheyLeftTheWorker(t *testing.T) {
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	s.holdSnapshotEnd = make(chan struct{})
	h.carrier.streams <- s
	before := time.Now()
	run(t, h)

	hello := recvHello(t, s)
	assert.False(t, hello.SentAt.Before(before), "Hello left at %s, after the worker started at %s", hello.SentAt, before)
	assert.False(t, hello.SentAt.After(time.Now()))

	time.Sleep(100 * time.Millisecond) // several heartbeat intervals of 20 ms
	released := time.Now()
	close(s.holdSnapshotEnd)
	for range 3 {
		hb := recvHeartbeat(t, s)
		assert.False(t, hb.SentAt.Before(released), "a heartbeat that waited since before %s says it left at %s", released, hb.SentAt)
	}
}

// Welcome carries execution-controller's first heartbeat, so the worker knows
// how far its clock is off before it takes its snapshot, whose moments it
// tells in server time, and before any intent reaches it. The offset is
// reported like one a later heartbeat gives.
func TestWelcomesHeartbeatGivesTheClockOffsetBeforeTheSnapshot(t *testing.T) {
	var gauge clock.Gauge
	var atSnapshot clock.Reading
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4), onSnapshot: func() { atSnapshot = gauge.Read() }}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithClock(&gauge), connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 1, Heartbeat: heartbeat(3 * time.Second)})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	c := nextChecks(t, s, 5*time.Second)

	require.NotNil(t, c, "the first measured offset is reported")
	assert.True(t, c.ClockOffsetKnown)
	assert.InDelta(t, 3.0, c.ClockOffset.Seconds(), 0.2)
	assert.True(t, atSnapshot.Known, "the snapshot is taken with the offset known")
	assert.InDelta(t, 3.0, atSnapshot.Offset.Seconds(), 0.2)
}

// A heartbeat's arrival is noted as it arrives, not when the worker comes to
// it: here the worker takes 400 ms over an intent while the heartbeat waits,
// which would read as a clock 200 ms ahead.
func TestAHeartbeatThatWaitsForTheWorkerDoesNotMoveItsOffset(t *testing.T) {
	var gauge clock.Gauge
	taking := make(chan struct{}, 1)
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4), onTake: func() {
		taking <- struct{}{}
		time.Sleep(400 * time.Millisecond)
	}}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithClock(&gauge), connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- protocol.Incoming{Intent: &protocol.Intent{Number: 1, Epoch: 1}}
	select {
	case <-taking:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never took the intent")
	}
	s.incoming <- beat(0)

	require.Eventually(t, func() bool { return gauge.Read().Known }, 5*time.Second, 10*time.Millisecond)
	assert.InDelta(t, 0, gauge.Read().Offset.Seconds(), 0.05)
}

// recordingObserver records what the connector tells its observer.
type recordingObserver struct {
	mu       sync.Mutex
	results  []string
	open     []bool
	intents  int
	offsets  []time.Duration
	problems []string
}

func (o *recordingObserver) Problem(problem string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.problems = append(o.problems, problem)
}

func (o *recordingObserver) Connection(result ports.ConnectionResult) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.results = append(o.results, string(result))
}
func (o *recordingObserver) ConnectionOpen(open bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.open = append(o.open, open)
}
func (o *recordingObserver) IntentTaken() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.intents++
}
func (o *recordingObserver) ClockOffset(d time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.offsets = append(o.offsets, d)
}
func (o *recordingObserver) snapshot() recordingObserver {
	o.mu.Lock()
	defer o.mu.Unlock()
	return recordingObserver{results: append([]string(nil), o.results...), open: append([]bool(nil), o.open...),
		intents: o.intents, offsets: append([]time.Duration(nil), o.offsets...), problems: append([]string(nil), o.problems...)}
}

// The connector tells its observer how each connection went, whether one is
// open, each intent it takes at a current epoch and each clock offset it
// measures.
func TestTheObserverHearsConnectionsIntentsAndTheClock(t *testing.T) {
	obs := &recordingObserver{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithObserver(obs))
	refused := newFakeStream(protocol.Welcome{Refusal: &protocol.Refusal{Reason: "version_unsupported"}})
	h.carrier.streams <- refused
	h.carrier.openErrs = []error{errors.New("dial failed")}
	s := newFakeStream(protocol.Welcome{Epoch: 4})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	s.incoming <- protocol.Incoming{Intent: &protocol.Intent{Number: 1, Epoch: 4}}
	s.incoming <- beat(3 * time.Second)

	require.Eventually(t, func() bool {
		o := obs.snapshot()
		return o.intents == 1 && len(o.offsets) == 1
	}, 5*time.Second, 10*time.Millisecond)
	o := obs.snapshot()
	assert.Equal(t, []string{"failed", "refused", "welcomed"}, o.results)
	assert.Equal(t, []bool{true}, o.open)
	assert.InDelta(t, 3.0, o.offsets[0].Seconds(), 0.2)

	s.Close()
	require.Eventually(t, func() bool {
		o := obs.snapshot()
		return len(o.open) == 2 && !o.open[1]
	}, 5*time.Second, 10*time.Millisecond)
}

// When a proxy opens the traffic, the worker says so in its log, counts the
// connection as inspected and shows the problem in its status until a
// connection is welcomed. It keeps connecting with a growing wait, and does
// not register again: its certificate was never shown to
// execution-controller.
func TestAnInspectingProxyIsLoggedObservedAndRetried(t *testing.T) {
	obs, status := &recordingObserver{}, &recordingObserver{}
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewJSONHandler(logs, nil)),
		connector.WithObserver(obs), connector.WithStatus(status))
	inspected := &ports.InspectedError{Address: "continuo.example.com:443", Proxy: "proxy.acme.internal:3128", Issuer: "CN=Acme Inspection CA"}
	h.carrier.openErrs = []error{fmt.Errorf("open: %w", inspected), fmt.Errorf("open: %w", inspected), errors.New("dial failed")}
	s := newFakeStream(protocol.Welcome{Epoch: 2})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	assert.Equal(t, []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}, []time.Duration{<-h.delays, <-h.delays, <-h.delays})
	require.Eventually(t, func() bool { return len(status.snapshot().open) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{"inspected", "inspected", "failed", "welcomed"}, obs.snapshot().results)
	st := status.snapshot()
	assert.Equal(t, []string{inspected.Error(), inspected.Error(), "", ""}, st.problems,
		"the problem shows while a proxy inspects the traffic, and clears once it no longer does")
	assert.Equal(t, []bool{true}, st.open, "the status hears the welcomed connection open")
	assert.Equal(t, 1, h.carrier.registerCount(), "an inspecting proxy is no refused certificate")
	assert.Contains(t, logs.String(), `"level":"ERROR","msg":"a proxy inspects traffic to continuo.example.com:443; add it to the inspection exclusion list`)
}

// When the worker certificate authority changed, the worker says so in its
// log and its status, counts the connection as failed and keeps connecting.
func TestAChangedWorkerAuthorityIsLoggedAndShown(t *testing.T) {
	obs, status := &recordingObserver{}, &recordingObserver{}
	logs := &syncBuffer{}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewJSONHandler(logs, nil)),
		connector.WithObserver(obs), connector.WithStatus(status))
	changed := &ports.AuthorityChangedError{Address: "execution-controller:50057", Issuer: "CN=continuo worker CA"}
	h.carrier.openErrs = []error{fmt.Errorf("open: %w", changed)}
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	require.Eventually(t, func() bool { return len(status.snapshot().open) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{"failed", "welcomed"}, obs.snapshot().results)
	assert.Equal(t, []string{changed.Error(), ""}, status.snapshot().problems)
	assert.Contains(t, logs.String(), `"level":"ERROR","msg":"the certificate of execution-controller:50057 names the worker certificate authority`)
}

// An execution-controller that stops reading while the worker sends its
// snapshot blocks a Send; the silence limit still closes the stream.
func TestSilenceClosesAStreamWhoseSnapshotSendIsStuck(t *testing.T) {
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4),
		snap: []protocol.Outgoing{{Progress: &protocol.Progress{Attempt: "a-1", Snapshot: true}}, {SnapshotDone: &protocol.SnapshotDone{}}}}
	h := newHarnessWaiting(t, shortSilence, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	s.stuckOnSnapshot = true
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	select {
	case <-s.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked snapshot Send kept the stream open past the silence limit")
	}
}
