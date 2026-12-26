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
	call, answer, err := openAnswered(ctx, "Output", workerv1.NewWorkerConnectionClient(s.conn).Output,
		&workerv1.OutputChunk{Attempt: att, Container: container, StartedAt: timestamppb.New(startedAt)})
	if err != nil {
		return nil, ports.OutputOpened{}, err
	}
	return outputCall{call}, ports.OutputOpened{StoredUpTo: answer.GetStoredUpTo(), Ended: answer.GetEnded(), Refused: answer.GetRefused()}, nil
}

// outputCall is one open Output call.
type outputCall struct {
	*answeredCall[workerv1.OutputChunk, workerv1.OutputAnswer]
}

func (c outputCall) Send(offset uint64, data []byte) error {
	return c.send(&workerv1.OutputChunk{Offset: offset, Data: data})
}

// End sends the end, closes the worker's side, and waits for
// execution-controller to end the call, which it does once it stored every
// message. It always sends the time, the zero time included: execution-controller
// reads the zero time as no time, and a time left out as 1970.
func (c outputCall) End(end protocol.OutputEnd) error {
	if err := c.send(&workerv1.OutputChunk{End: &workerv1.OutputEnd{
		ExitCode: end.ExitCode, Reason: end.Reason, FinishedAt: timestamppb.New(end.FinishedAt)}}); err != nil {
		return err
	}
	if err := c.stream.CloseSend(); err != nil {
		return fmt.Errorf("close the Output call: %w", classify(err))
	}
	for {
		if _, err := c.stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("store the output's end: %w", classify(err))
		}
	}
}
