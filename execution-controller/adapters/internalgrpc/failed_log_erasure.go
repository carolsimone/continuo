package internalgrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/service/failedlogerasure"
)

// EraseTenant erases the failure text of every deployment of the caller's
// tenant (failedlogerasure.Service.EraseTenant).
func (s *Server) EraseTenant(ctx context.Context, req *executionv1.EraseTenantRequest) (*executionv1.FailedLogErasureResult, error) {
	if s.failedLogErasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	r, err := s.failedLogErasure.EraseTenant(ctx, req.GetTenantId(), failedLogErasureRequest(req.GetReason(), req.GetDryRun()))
	return s.failedLogErasureAnswer(r, err)
}

// EraseAttempts erases the failure text of the named attempts
// (failedlogerasure.Service.EraseAttempts).
func (s *Server) EraseAttempts(ctx context.Context, req *executionv1.EraseAttemptsRequest) (*executionv1.FailedLogErasureResult, error) {
	if s.failedLogErasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	refs := make([]failedlogerasure.AttemptRef, len(req.GetAttempts()))
	for i, a := range req.GetAttempts() {
		refs[i] = failedlogerasure.AttemptRef{TaskID: a.GetTaskId(), Attempt: int(a.GetAttempt())}
	}
	r, err := s.failedLogErasure.EraseAttempts(ctx, refs, failedLogErasureRequest(req.GetReason(), req.GetDryRun()))
	return s.failedLogErasureAnswer(r, err)
}

// ErasePrecedents erases the failure text of the leg nodes of the named
// failure precedents (failedlogerasure.Service.ErasePrecedents).
func (s *Server) ErasePrecedents(ctx context.Context, req *executionv1.ErasePrecedentsRequest) (*executionv1.FailedLogErasureResult, error) {
	if s.failedLogErasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	refs := make([]failedlogerasure.PrecedentRef, len(req.GetPrecedents()))
	for i, p := range req.GetPrecedents() {
		refs[i] = failedlogerasure.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()}
	}
	r, err := s.failedLogErasure.ErasePrecedents(ctx, refs, failedLogErasureRequest(req.GetReason(), req.GetDryRun()))
	return s.failedLogErasureAnswer(r, err)
}

func failedLogErasureRequest(reason string, dryRun bool) failedlogerasure.Request {
	return failedlogerasure.Request{Reason: reason, DryRun: dryRun}
}

// failedLogErasureAnswer maps a failed-log erasure's result: a malformed call is
// INVALID_ARGUMENT, a refusal while work still runs FAILED_PRECONDITION with
// the refusal's text, and any other failure INTERNAL, its cause logged.
func (s *Server) failedLogErasureAnswer(r failedlogerasure.Result, err error) (*executionv1.FailedLogErasureResult, error) {
	switch {
	case err == nil:
		return &executionv1.FailedLogErasureResult{FailedLogCopies: r.FailedLogCopies, FailureMessages: r.FailureMessages}, nil
	case errors.Is(err, failedlogerasure.ErrInvalidRequest):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, failedlogerasure.ErrStillRunning):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	s.logger.Error("Failed-log erasure failed; the same call may be sent again", "error", err)
	return nil, status.Error(codes.Internal, "execution-controller could not finish the failed-log erasure; send the same call again")
}
