package workergrpc

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// handStream is a control stream whose worker is the test: Recv returns what
// the test puts on in, and Send waits until the test takes the message from
// out. A real stream cannot stand here: gRPC keeps many messages the worker has
// not read before a Send waits.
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

// next takes the next message execution-controller sends.
func (s *handStream) next(t *testing.T) *workerv1.ToWorker {
	t.Helper()
	select {
	case m := <-s.out:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("execution-controller sent nothing")
		return nil
	}
}

// welcomed is the control stream of a worker just welcomed, on a server that
// sends a heartbeat every 20 ms.
func welcomed(t *testing.T) *handStream {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pacing := DefaultPacing()
	pacing.Heartbeat = 20 * time.Millisecond
	s := &Server{logger: logger, pacing: pacing, stopping: make(chan struct{}), live: map[*leaver]struct{}{},
		sessions: workerconn.NewSessions(takeAll{}, fakes.NewFakeDatabaseClock(time.Now()), domain.NewJudge("", 1), "ec-test", logger)}
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), identityKey{},
		domain.Identity{TenantID: "default", WorkerID: "worker"}))
	stream := &handStream{ctx: ctx, in: make(chan *workerv1.FromWorker, 1), out: make(chan *workerv1.ToWorker)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.Attempts(stream)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the connection outlived its stream")
		}
	})
	stream.in <- &workerv1.FromWorker{Body: &workerv1.FromWorker_Hello{Hello: &workerv1.Hello{
		WorkerId: "worker", ProtocolVersions: []uint32{1}}}}
	require.NotNil(t, stream.next(t).GetWelcome().GetAccepted())
	return stream
}

// A heartbeat that waited behind another message says when it left, not when
// it was queued: the wait is no part of the worker's clock offset.
func TestAHeartbeatSaysWhenItLeftNotWhenItWasQueued(t *testing.T) {
	stream := welcomed(t)

	time.Sleep(300 * time.Millisecond) // The first heartbeat waits to be read, the next ones behind it.
	read := time.Now()
	require.NotNil(t, stream.next(t).GetHeartbeat())
	second := stream.next(t).GetHeartbeat()

	require.NotNil(t, second)
	assert.Greater(t, second.GetSentAt().AsTime(), read.Add(-100*time.Millisecond))
}
