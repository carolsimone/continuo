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

// ReadLog sends the full log of a production attempt from the customer's
// bucket, through the worker (logreads.Service.Read): the header, then the
// log's bytes. An attempt the port holds no production attempt for is
// NOT_FOUND, one with no log in the bucket FAILED_PRECONDITION, a worker that
// does not answer DEADLINE_EXCEEDED, one that cannot send the log ABORTED, a
// task id that is no id INVALID_ARGUMENT and a failed read UNAVAILABLE.
func (s *Server) ReadLog(req *executionv1.ReadLogRequest, stream executionv1.WorkerQuery_ReadLogServer) error {
	if s.reads == nil {
		return status.Error(codes.Unimplemented, "this port reads no logs")
	}
	taskID, err := uuid.Parse(req.GetTaskId())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "the task id %q is no id", req.GetTaskId())
	}
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(s.stopping, cancel)
	defer stop()
	err = s.reads.Read(ctx, taskID, int(req.GetAttempt()), func(e logreads.Event) error {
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
	s.logger.Warn("Reading an attempt's log from the customer's bucket failed", "task_id", taskID, "attempt", req.GetAttempt(), "error", err)
	return status.Error(codes.Unavailable, "the log cannot be read now")
}
