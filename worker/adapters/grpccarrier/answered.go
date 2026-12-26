package grpccarrier

import (
	"context"
	"errors"
	"fmt"
	"io"

	"google.golang.org/grpc"
)

// answeredCall is an open call of the worker whose first message
// execution-controller answered, and on which the worker then only sends.
type answeredCall[Req, Res any] struct {
	stream grpc.BidiStreamingClient[Req, Res]
	cancel context.CancelFunc
	// name names the call in its errors.
	name string
}

// openAnswered opens a call with open and sends first on it. It returns the call
// with execution-controller's answer.
func openAnswered[Req, Res any](ctx context.Context, name string, open func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[Req, Res], error),
	first *Req) (*answeredCall[Req, Res], *Res, error) {
	ctx, cancel := context.WithCancel(ctx)
	stream, err := open(ctx)
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("open the %s call: %w", name, classify(err))
	}
	c := &answeredCall[Req, Res]{stream: stream, cancel: cancel, name: name}
	if err := c.send(first); err != nil {
		cancel()
		return nil, nil, err
	}
	answer, err := stream.Recv()
	if err != nil {
		cancel()
		return nil, nil, fmt.Errorf("read the answer to the %s call: %w", name, classify(err))
	}
	return c, answer, nil
}

// send sends m; when execution-controller ended the call, the error is the
// call's status.
func (c *answeredCall[Req, Res]) send(m *Req) error {
	err := c.stream.Send(m)
	if errors.Is(err, io.EOF) {
		if _, err = c.stream.Recv(); err == nil || errors.Is(err, io.EOF) {
			err = errors.New("execution-controller ended the call")
		}
	}
	if err != nil {
		return fmt.Errorf("send on the %s call: %w", c.name, classify(err))
	}
	return nil
}

// Close abandons the call.
func (c *answeredCall[Req, Res]) Close() { c.cancel() }
