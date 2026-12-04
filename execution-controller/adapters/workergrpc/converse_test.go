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

// A worker that keeps the transport open but stops reading fills the
// stream's flow-control window, so a heartbeat's Send blocks. The silence
// limit still closes the stream, so its lease is released.
func TestSilenceClosesAStreamWhoseSendIsStuck(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := &Server{logger: logger, heartbeat: 10 * time.Millisecond, silence: 200 * time.Millisecond,
		stopping: make(chan struct{}),
		sessions: workerconn.NewSessions(nil, domain.NewJudge("", 1), "ec-test", logger)}
	stream := &stuckStream{ctx: context.Background(), release: make(chan struct{})}
	defer close(stream.release)
	silence := time.NewTimer(s.silence)

	done := make(chan struct{})
	go func() {
		_ = s.converse(stream.ctx, stream, logger, make(chan *workerv1.FromWorker), make(chan error), silence)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a blocked Send kept the stream open past the silence limit")
	}
}
