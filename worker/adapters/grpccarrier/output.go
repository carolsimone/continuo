package grpccarrier

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Output opens the Output call of one container of an attempt on the control
// stream's connection: it sends the first message, which names the attempt
// and the container and says when the container started, and returns
// execution-controller's answer to it.
func (s *stream) Output(ctx context.Context, att, container string, startedAt time.Time) (ports.OutputCall, ports.OutputOpened, error) {
	ctx, cancel := context.WithCancel(ctx)
	call, err := workerv1.NewWorkerConnectionClient(s.conn).Output(ctx)
	if err != nil {
		cancel()
		return nil, ports.OutputOpened{}, fmt.Errorf("open an output stream: %w", classify(err))
	}
	if err := call.Send(&workerv1.OutputChunk{Attempt: att, Container: container, StartedAt: timestamppb.New(startedAt)}); err != nil {
		cancel()
		return nil, ports.OutputOpened{}, fmt.Errorf("name the output: %w", classify(err))
	}
	answer, err := call.Recv()
	if err != nil {
		cancel()
		return nil, ports.OutputOpened{}, fmt.Errorf("read the answer to the output stream: %w", classify(err))
	}
	return &outputCall{call: call, cancel: cancel},
		ports.OutputOpened{StoredUpTo: answer.GetStoredUpTo(), Ended: answer.GetEnded(), Refused: answer.GetRefused()}, nil
}

// outputCall is one open Output call.
type outputCall struct {
	call   workerv1.WorkerConnection_OutputClient
	cancel context.CancelFunc
}

func (c *outputCall) Send(offset uint64, data []byte) error {
	return c.send(&workerv1.OutputChunk{Offset: offset, Data: data})
}

// End sends the end, closes the worker's side, and waits for
// execution-controller to end the call, which it does once it stored every
// message.
func (c *outputCall) End(end protocol.OutputEnd) error {
	if err := c.send(&workerv1.OutputChunk{End: &workerv1.OutputEnd{
		ExitCode: end.ExitCode, Reason: end.Reason, FinishedAt: timestamppb.New(end.FinishedAt)}}); err != nil {
		return err
	}
	if err := c.call.CloseSend(); err != nil {
		return fmt.Errorf("close the output stream: %w", classify(err))
	}
	for {
		if _, err := c.call.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("store the output's end: %w", classify(err))
		}
	}
}

func (c *outputCall) Close() { c.cancel() }

// send sends m; when execution-controller ended the call, the error is the
// call's status.
func (c *outputCall) send(m *workerv1.OutputChunk) error {
	err := c.call.Send(m)
	if errors.Is(err, io.EOF) {
		_, err = c.call.Recv()
		if err == nil || errors.Is(err, io.EOF) {
			err = errors.New("execution-controller ended the output stream")
		}
	}
	if err != nil {
		return fmt.Errorf("send the output: %w", classify(err))
	}
	return nil
}
