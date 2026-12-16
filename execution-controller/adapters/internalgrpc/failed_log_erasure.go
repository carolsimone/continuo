package internalgrpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/service/erasure"
)

// EraseTenant erases the failure text of every deployment of the caller's
// tenant (erasure.Service.EraseTenant).
func (s *Server) EraseTenant(ctx context.Context, req *executionv1.EraseTenantRequest) (*executionv1.ErasureResult, error) {
	if s.erasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	r, err := s.erasure.EraseTenant(ctx, req.GetTenantId(), erasureRequest(req.GetReason(), req.GetDryRun()))
	return s.erasureAnswer(r, err)
}

// EraseAttempts erases the failure text of the named attempts
// (erasure.Service.EraseAttempts).
func (s *Server) EraseAttempts(ctx context.Context, req *executionv1.EraseAttemptsRequest) (*executionv1.ErasureResult, error) {
	if s.erasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	refs := make([]erasure.AttemptRef, len(req.GetAttempts()))
	for i, a := range req.GetAttempts() {
		refs[i] = erasure.AttemptRef{TaskID: a.GetTaskId(), Attempt: int(a.GetAttempt())}
	}
	r, err := s.erasure.EraseAttempts(ctx, refs, erasureRequest(req.GetReason(), req.GetDryRun()))
	return s.erasureAnswer(r, err)
}

// ErasePrecedents erases the failure text of the leg nodes of the named
// failure precedents (erasure.Service.ErasePrecedents).
func (s *Server) ErasePrecedents(ctx context.Context, req *executionv1.ErasePrecedentsRequest) (*executionv1.ErasureResult, error) {
	if s.erasure == nil {
		return nil, status.Error(codes.Unimplemented, "this port erases no failed logs")
	}
	refs := make([]erasure.PrecedentRef, len(req.GetPrecedents()))
	for i, p := range req.GetPrecedents() {
		refs[i] = erasure.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()}
	}
	r, err := s.erasure.ErasePrecedents(ctx, refs, erasureRequest(req.GetReason(), req.GetDryRun()))
	return s.erasureAnswer(r, err)
}

func erasureRequest(reason string, dryRun bool) erasure.Request {
	return erasure.Request{Reason: reason, DryRun: dryRun}
}

// erasureAnswer maps an erasure's result: a malformed call is
// INVALID_ARGUMENT, a refusal while work still runs FAILED_PRECONDITION with
// the refusal's text, and any other failure INTERNAL, its cause logged.
func (s *Server) erasureAnswer(r erasure.Result, err error) (*executionv1.ErasureResult, error) {
	switch {
	case err == nil:
		return &executionv1.ErasureResult{FailedLogCopies: r.FailedLogCopies, FailureMessages: r.FailureMessages,
			FailureLines: r.FailureLines}, nil
	case errors.Is(err, erasure.ErrInvalidRequest):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, erasure.ErrStillRunning):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	}
	s.logger.Error("Failed-log erasure failed; the same call may be sent again", "error", err)
	return nil, status.Error(codes.Internal, "execution-controller could not finish the erasure; send the same call again")
}
