package internalgrpc

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
)

// WatchOutput sends the live output and the live numbers of a production
// attempt until the attempt ended, the caller leaves or the port shuts down.
// An attempt the port holds no production attempt for is NOT_FOUND; a task id
// that is no id or a cursor of no entry's form is INVALID_ARGUMENT; a failed
// read is UNAVAILABLE.
func (s *Server) WatchOutput(req *executionv1.WatchOutputRequest, stream executionv1.WorkerQuery_WatchOutputServer) error {
	if s.output == nil {
		return status.Error(codes.Unimplemented, "this port serves no live output")
	}
	taskID, err := uuid.Parse(req.GetTaskId())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "the task id %q is no id", req.GetTaskId())
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(s.stopping, cancel)
	defer stop()
	err = s.output.Watch(ctx, taskID, int(req.GetAttempt()), req.GetAfter(), func(e model.WatchEvent) error {
		return stream.Send(eventToProto(e))
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, liveoutput.ErrAttemptNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, liveoutput.ErrMalformed):
		return status.Error(codes.InvalidArgument, err.Error())
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	s.logger.Warn("Watching an attempt's live output failed", "task_id", taskID, "attempt", req.GetAttempt(), "error", err)
	return status.Error(codes.Unavailable, "the live output cannot be read now")
}

// eventToProto is the wire form of one watch event.
func eventToProto(e model.WatchEvent) *executionv1.OutputEvent {
	switch {
	case e.Entry != nil:
		en := e.Entry
		switch en.Kind {
		case model.OutputStarted:
			return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_ContainerStarted{ContainerStarted: &executionv1.ContainerStarted{
				Cursor: en.Cursor, Container: en.Container, At: timestampOrNil(en.At)}}}
		case model.OutputEnded:
			return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_ContainerEnded{ContainerEnded: &executionv1.ContainerEnded{
				Cursor: en.Cursor, Container: en.Container, ExitCode: en.ExitCode, Reason: en.Reason, At: timestampOrNil(en.At)}}}
		default:
			return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Printed{Printed: &executionv1.OutputPrinted{
				Cursor: en.Cursor, Container: en.Container, Offset: en.Offset, Data: en.Data}}}
		}
	case e.Accepted != nil:
		return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Accepted{Accepted: &executionv1.AttemptAccepted{At: timestamppb.New(*e.Accepted)}}}
	case e.Connection != nil:
		c := &executionv1.WorkerConnectionState{WorkerId: e.Connection.WorkerID, Up: e.Connection.Up}
		if e.Connection.DownSince != nil {
			c.DownSince = timestamppb.New(*e.Connection.DownSince)
		}
		return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Connection{Connection: c}}
	case e.Numbers != nil:
		return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Numbers{Numbers: numbersToProto(*e.Numbers)}}
	case e.Queries != nil:
		return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Queries{Queries: queriesToProto(*e.Queries)}}
	}
	return &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Ended{Ended: &executionv1.AttemptEnded{Status: string(e.Ended)}}}
}
