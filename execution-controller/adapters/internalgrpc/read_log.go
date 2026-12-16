package internalgrpc

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/service/logreads"
)

// ReadLog sends the full log of an attempt from the customer's bucket,
// through the worker (logreads.Service.Read, or ReadAttempt when the request
// names the attempt by its id): the header, then the log's bytes. An attempt
// the port does not hold is NOT_FOUND, one with no log in the bucket
// FAILED_PRECONDITION, a worker that does not answer DEADLINE_EXCEEDED, one
// that cannot send the log ABORTED, a task id or attempt id that is no id
// INVALID_ARGUMENT and a failed read UNAVAILABLE.
func (s *Server) ReadLog(req *executionv1.ReadLogRequest, stream executionv1.WorkerQuery_ReadLogServer) error {
	if s.reads == nil {
		return status.Error(codes.Unimplemented, "this port reads no logs")
	}
	read, err := s.logRead(req)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(s.stopping, cancel)
	defer stop()
	err = read(ctx, func(e logreads.Event) error {
		if h := e.Header; h != nil {
			return stream.Send(&executionv1.ReadLogResponse{Part: &executionv1.ReadLogResponse_Header{Header: &executionv1.ReadLogHeader{
				WorkerId: h.WorkerID, WorkerUp: h.WorkerUp, Location: h.Location, Complete: h.Complete}}})
		}
		return stream.Send(&executionv1.ReadLogResponse{Part: &executionv1.ReadLogResponse_Data{Data: e.Data}})
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, logreads.ErrAttemptNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, logreads.ErrNoCustomerLog):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, logreads.ErrNoAnswer):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, logreads.ErrWorkerProblem):
		return status.Error(codes.Aborted, err.Error())
	case ctx.Err() != nil:
		return status.FromContextError(ctx.Err()).Err()
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	s.logger.Warn("Reading an attempt's log from the customer's bucket failed", "task_id", req.GetTaskId(), "attempt", req.GetAttempt(),
		"attempt_id", req.GetAttemptId(), "error", err)
	return status.Error(codes.Unavailable, "the log cannot be read now")
}

// logRead returns the read of the attempt req names: by its id when
// attempt_id is set, otherwise by its task and number. An id that is no id
// is INVALID_ARGUMENT.
func (s *Server) logRead(req *executionv1.ReadLogRequest) (func(context.Context, func(logreads.Event) error) error, error) {
	if raw := req.GetAttemptId(); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "the attempt id %q is no id", raw)
		}
		return func(ctx context.Context, send func(logreads.Event) error) error {
			return s.reads.ReadAttempt(ctx, id, send)
		}, nil
	}
	taskID, err := uuid.Parse(req.GetTaskId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "the task id %q is no id", req.GetTaskId())
	}
	attempt := int(req.GetAttempt())
	return func(ctx context.Context, send func(logreads.Event) error) error {
		return s.reads.Read(ctx, taskID, attempt, send)
	}, nil
}
