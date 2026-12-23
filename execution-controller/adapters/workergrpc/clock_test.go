package workergrpc

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// handStream is a control stream whose worker is the test: Recv returns what
// the test puts on in, and Send waits until the test takes the message from
// out, as it does for a worker that stopped reading.
type handStream struct {
	grpc.ServerStream
	ctx context.Context
	in  chan *workerv1.FromWorker
	out chan *workerv1.ToWorker
}

func (s *handStream) Context() context.Context { return s.ctx }

func (s *handStream) Send(m *workerv1.ToWorker) error {
	select {
	case s.out <- m:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *handStream) Recv() (*workerv1.FromWorker, error) {
	select {
	case m := <-s.in:
		return m, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// heartbeat takes the next message, which must be a heartbeat.
func (s *handStream) heartbeat(t *testing.T) *workerv1.Heartbeat {
	t.Helper()
	select {
	case m := <-s.out:
		require.NotNil(t, m.GetHeartbeat(), "got %T", m.GetBody())
		return m.GetHeartbeat()
	case <-time.After(5 * time.Second):
		t.Fatal("no heartbeat")
		return nil
	}
}

// welcomed is the control stream of a worker just welcomed, on a server that
// sends a heartbeat every 20 ms and keeps the workers' leases in repo, whose
// clock is this machine's.
func welcomed(t *testing.T, repo repository.WorkerConnectionRepository) *handStream {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pacing := DefaultPacing()
	pacing.Heartbeat = 20 * time.Millisecond
	s := &Server{logger: logger, pacing: pacing, stopping: make(chan struct{}), live: map[*leaver]struct{}{},
		sessions: workerconn.NewSessions(repo, domain.NewJudge("", 1), "ec-test", logger)}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), identityKey{},
		domain.Identity{TenantID: "default", WorkerID: "worker"}))
	stream := &handStream{ctx: ctx, in: make(chan *workerv1.FromWorker), out: make(chan *workerv1.ToWorker)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Attempts(stream)
	}()
	t.Cleanup(func() { cancel(); <-done })
	stream.in <- &workerv1.FromWorker{Body: &workerv1.FromWorker_Hello{Hello: &workerv1.Hello{
		WorkerId: "worker", ProtocolVersions: []uint32{1}}}}
	require.NotNil(t, (<-stream.out).GetWelcome().GetAccepted())
	return stream
}

// A heartbeat that waited behind another message says when it left, not when
// it was queued: the wait is no part of the worker's clock offset.
func TestAHeartbeatSaysWhenItLeftNotWhenItWasQueued(t *testing.T) {
	stream := welcomed(t, takeAll{})

	time.Sleep(300 * time.Millisecond) // The first heartbeat waits to be read, the next ones behind it.
	read := time.Now()
	stream.heartbeat(t)
	next := stream.heartbeat(t)

	assert.Greater(t, next.GetSentAt().AsTime(), read.Add(-100*time.Millisecond))
}

// slowReports is takeAll that takes a check report only once release is
// closed.
type slowReports struct {
	takeAll
	release chan struct{}
}

func (r slowReports) Report(context.Context, string, domain.Lease, domain.CheckReport) error {
	<-r.release
	return nil
}

// A message of the worker arrives when it reaches execution-controller, not
// when it is handled: a heartbeat that waits behind a slow write arrived
// before it.
func TestTheWorkersHeartbeatArrivesBeforeItIsHandled(t *testing.T) {
	repo := slowReports{release: make(chan struct{})}
	stream := welcomed(t, repo)
	stream.in <- &workerv1.FromWorker{Body: &workerv1.FromWorker_Checks{Checks: &workerv1.CheckResults{Ready: true}}}
	left := time.Now()
	stream.in <- &workerv1.FromWorker{Body: &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{SentAt: timestamppb.New(left)}}}

	time.Sleep(300 * time.Millisecond)
	released := time.Now()
	close(repo.release)

	for range 50 {
		if hb := stream.heartbeat(t); hb.GetWorkerSentAt() != nil {
			require.True(t, left.Equal(hb.GetWorkerSentAt().AsTime()))
			assert.Less(t, hb.GetReceivedAt().AsTime(), released.Add(-100*time.Millisecond))
			return
		}
	}
	t.Fatal("no heartbeat answers the worker's")
}
