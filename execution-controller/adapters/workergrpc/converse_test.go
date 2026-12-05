package workergrpc

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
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

func (takeAll) Take(_ context.Context, t domain.Taking, _ time.Duration) (domain.Lease, time.Time, error) {
	return domain.Lease{Identity: t.Identity, Epoch: 1}, time.Now(), nil
}
func (takeAll) Renew(context.Context, string, []domain.Lease, time.Duration) (time.Time, []domain.LostLease, error) {
	return time.Now(), nil, nil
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
	sessions := workerconn.NewSessions(takeAll{}, domain.NewJudge("", 1), "ec-test", logger)
	pacing := DefaultPacing()
	pacing.Heartbeat, pacing.Silence = 10*time.Millisecond, 200*time.Millisecond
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
			make(chan *workerv1.FromWorker), make(chan error), silence)
	}()

	select {
	case reason := <-done:
		require.Equal(t, domain.DisconnectStoppedReading, reason, "the worker stopped reading its heartbeats")
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked Send kept the stream open")
	}
}
