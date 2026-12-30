package workergrpc

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"
)

// stuckStream is a control stream whose peer stopped reading: every Send
// blocks until the test ends.
type stuckStream struct {
	grpc.ServerStream
	ctx     context.Context
	release chan struct{}
}

func (s *stuckStream) Context() context.Context { return s.ctx }
func (s *stuckStream) Send(*workerv1.ToWorker) error {
	<-s.release
	return io.EOF
}
func (s *stuckStream) Recv() (*workerv1.FromWorker, error) { select {} }

// takeAll is a WorkerConnectionRepository that gives every connection the
// lease at epoch 1 and keeps nothing.
type takeAll struct{}

func (takeAll) Take(_ context.Context, t domain.Taking, _ time.Duration) (domain.Lease, error) {
	return domain.Lease{Identity: t.Identity, Epoch: 1}, nil
}
func (takeAll) Renew(context.Context, string, []domain.Lease, time.Duration) ([]domain.LostLease, error) {
	return nil, nil
}
func (takeAll) Release(context.Context, string, domain.Lease, domain.DisconnectReason) error {
	return nil
}
func (takeAll) Report(context.Context, string, domain.Lease, domain.CheckReport) error { return nil }
func (takeAll) Statuses(context.Context) ([]domain.Status, time.Time, error) {
	return nil, time.Now(), nil
}
func (takeAll) CountTakeover(context.Context, domain.Identity) (domain.Holder, error) {
	return domain.Holder{}, nil
}
func (takeAll) Removed(context.Context, domain.Identity) (bool, error) { return false, nil }

// A worker that keeps the transport open but stops reading fills the
// stream's flow-control window, so a heartbeat's Send blocks. The stream is
// still closed, so its lease is released.
func TestAStreamWhoseSendIsStuckCloses(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sessions := workerconn.NewSessions(takeAll{}, fakes.NewFakeDatabaseClock(time.Now()), domain.NewJudge("", 1), "ec-test", logger)
	pacing := DefaultPacing()
	// The silence limit outlasts the heartbeats that fill the send queue
	// (sendQueue of them, one every 10 ms), so a full queue ends the stream.
	pacing.Heartbeat, pacing.Silence = 10*time.Millisecond, 2*time.Second
	s := &Server{logger: logger, pacing: pacing, stopping: make(chan struct{}), sessions: sessions}
	id := domain.Identity{TenantID: "default", WorkerID: "worker"}
	conn, refusal, err := sessions.Open(context.Background(), id, domain.Hello{WorkerID: "worker", ProtocolVersions: []uint32{1}}, "")
	require.NoError(t, err)
	require.Nil(t, refusal)
	stream := &stuckStream{ctx: context.Background(), release: make(chan struct{})}
	defer close(stream.release)
	silence := time.NewTimer(s.pacing.Silence)

	done := make(chan domain.DisconnectReason, 1)
	go func() {
		done <- s.converse(stream.ctx, stream, logger, conn, &leaver{leave: make(chan struct{})},
			make(chan *workerv1.FromWorker), make(chan error), silence, domain.Hello{})
	}()

	select {
	case reason := <-done:
		require.Equal(t, domain.DisconnectStoppedReading, reason, "the worker stopped reading its heartbeats")
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked Send kept the stream open")
	}
}

// flakyReports is takeAll whose first Report fails, as when the database
// is briefly down; it records every report it was given.
type flakyReports struct {
	takeAll
	mu      sync.Mutex
	calls   int
	written []domain.CheckReport
}

func (f *flakyReports) Report(_ context.Context, _ string, _ domain.Lease, r domain.CheckReport) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.calls == 1 {
		return errors.New("database down")
	}
	f.written = append(f.written, r)
	return nil
}

func (f *flakyReports) snapshot() (int, []domain.CheckReport) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, append([]domain.CheckReport(nil), f.written...)
}

// openStream is a control stream whose Sends always succeed.
type openStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *openStream) Context() context.Context            { return s.ctx }
func (s *openStream) Send(*workerv1.ToWorker) error       { return nil }
func (s *openStream) Recv() (*workerv1.FromWorker, error) { select {} }

// A check report the database refused is written again at the next
// heartbeat interval, since the worker sends it only once, and is written
// only once after it succeeds.
func TestAFailedCheckReportIsWrittenAgain(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	repo := &flakyReports{}
	sessions := workerconn.NewSessions(repo, fakes.NewFakeDatabaseClock(time.Now()), domain.NewJudge("", 1), "ec-test", logger)
	pacing := DefaultPacing()
	pacing.Heartbeat, pacing.Silence = 20*time.Millisecond, 5*time.Second
	s := &Server{logger: logger, pacing: pacing, stopping: make(chan struct{}), sessions: sessions}
	id := domain.Identity{TenantID: "default", WorkerID: "worker"}
	conn, _, err := sessions.Open(context.Background(), id, domain.Hello{WorkerID: "worker", ProtocolVersions: []uint32{1}}, "")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	msgs := make(chan *workerv1.FromWorker, 1)
	done := make(chan struct{})
	go func() {
		_ = s.converse(ctx, &openStream{ctx: ctx}, logger, conn, &leaver{leave: make(chan struct{})},
			msgs, make(chan error), time.NewTimer(pacing.Silence), domain.Hello{})
		close(done)
	}()
	defer func() { cancel(); <-done }()

	msgs <- &workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Checks{Checks: &workerv1.CheckResults{
		Ready: true, ClockOffset: durationpb.New(2 * time.Second)}}}

	require.Eventually(t, func() bool { _, w := repo.snapshot(); return len(w) == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	calls, written := repo.snapshot()
	require.Equal(t, 2, calls, "written again once, then no more")
	require.Equal(t, domain.ClockOffset{Seconds: 2, Known: true}, written[0].ClockOffset)
}

// A check the worker reports as off is read as off, with its reason, and is
// no failed check: it never runs, so it never failed.
func TestAnOffCheckIsReadAsOffAndIsNoFailedCheck(t *testing.T) {
	const reason = "switched off: the install puts no Job network policy in the worker's namespace"
	r := checksFromProto(&workerv1.CheckResults{Ready: true, Results: []*workerv1.CheckResult{
		{Check: "quota", Problem: "no room"},
		{Check: "network_policy", Off: true, Problem: reason},
	}})

	assert.Equal(t, []domain.CheckResult{
		{Check: model.WorkerCheckQuota, Problem: "no room"},
		{Check: model.WorkerCheckNetworkPolicy, Off: true, Problem: reason},
	}, r.Checks)
	assert.Equal(t, []string{"quota"}, failedChecks(r))
}

// flakySizes is a repository.MaxJobSizeRepository whose first Store fails, as
// when the database is briefly down, which the real one cannot be made to do for
// one call; it keeps what it stored. It judges no lease, so no contract test
// holds it to the real repository, whose own rules the tests of
// max_job_size_test.go check on Postgres.
type flakySizes struct {
	mu     sync.Mutex
	failed bool
	stored []model.MaxJobSizes
}

func (f *flakySizes) Store(_ context.Context, _ string, _ domain.Lease, most model.MaxJobSizes) (time.Time, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.failed {
		f.failed = true
		return time.Time{}, false, errors.New("database down")
	}
	f.stored = append(f.stored, most)
	return time.Now(), true, nil
}

func (f *flakySizes) kept() []model.MaxJobSizes {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.stored)
}

// A maximum Job size the database refused is stored at the next heartbeat
// interval, since the worker tells it only once, and only once after it
// succeeds.
func TestAMaximumJobSizeThatFailedToStoreIsStoredAgain(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sessions := workerconn.NewSessions(takeAll{}, fakes.NewFakeDatabaseClock(time.Now()), domain.NewJudge("", 1), "ec-test", logger)
	repo, outbox := &flakySizes{}, &fakes.FakeOutboxRepository{}
	pacing := DefaultPacing()
	pacing.Heartbeat, pacing.Silence = 20*time.Millisecond, 5*time.Second
	s := &Server{logger: logger, pacing: pacing, stopping: make(chan struct{}), sessions: sessions,
		maxJobSizes: workerconn.NewMaxJobSizes(func() uow.UnitOfWork { return &fakes.FakeUnitOfWork{MaxJobSizes: repo, Outbox: outbox} }, "ec-test")}
	id := domain.Identity{TenantID: "default", WorkerID: "worker"}
	told := model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000}}
	hello := domain.Hello{WorkerID: "worker", ProtocolVersions: []uint32{1}, MaxJobSizes: &told}
	conn, _, err := sessions.Open(context.Background(), id, hello, "")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.converse(ctx, &openStream{ctx: ctx}, logger, conn, &leaver{leave: make(chan struct{})},
			make(chan *workerv1.FromWorker), make(chan error), time.NewTimer(pacing.Silence), hello)
		close(done)
	}()
	defer func() { cancel(); <-done }()

	require.Eventually(t, func() bool { return len(repo.kept()) == 1 }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, []model.MaxJobSizes{told}, repo.kept(), "stored again once, then no more")
	assert.Len(t, outbox.Entries(), 1)
}
