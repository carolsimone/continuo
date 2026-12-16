package grpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	"github.com/carolsimone/continuo/agent-remediation/service/failedlogerasure"
	"github.com/carolsimone/continuo/pkg/identity"
)

// failedlogerasureservice is the subset of failedlogerasure.Service the FailedLogErasure server
// calls.
type FailedLogErasureService interface {
	EraseTenant(ctx context.Context, caller failedlogerasure.Caller, tenantID, reason string, dryRun bool) (failedlogerasure.Result, error)
	ErasePrecedents(ctx context.Context, caller failedlogerasure.Caller, refs []failedlogerasure.PrecedentRef, reason string, dryRun bool) (failedlogerasure.Result, error)
}

var _ FailedLogErasureService = (*failedlogerasure.Service)(nil)

// FailedLogErasureServer implements remediationv1.FailedLogErasureServer: it reads the
// caller's tenant and user id that the identity interceptor placed on the
// request's context, hands the request to the failed-log erasure service and maps its
// errors to gRPC status codes.
type FailedLogErasureServer struct {
	remediationv1.UnimplementedFailedLogErasureServer
	svc    FailedLogErasureService
	logger *slog.Logger
}

// NewFailedLogErasureServer returns a FailedLogErasureServer backed by svc. A nil logger logs
// to slog.Default().
func NewFailedLogErasureServer(svc FailedLogErasureService, logger *slog.Logger) *FailedLogErasureServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &FailedLogErasureServer{svc: svc, logger: logger}
}

// EraseTenant erases the failure text of the caller's tenant. INVALID_ARGUMENT
// for an empty reason or a tenant_id that is not the caller's,
// FAILED_PRECONDITION while a round of the tenant runs.
func (s *FailedLogErasureServer) EraseTenant(ctx context.Context, req *remediationv1.EraseTenantRequest) (*remediationv1.FailedLogErasureResult, error) {
	caller, err := requestCaller(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.svc.EraseTenant(ctx, caller, req.GetTenantId(), req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, s.failedLogErasureError("EraseTenant", err)
	}
	return resultToProto(res), nil
}

// ErasePrecedents erases the failure text of the named failure precedents.
// INVALID_ARGUMENT for an empty reason, no precedent or a precedent with no
// release or no node, FAILED_PRECONDITION while a round of a named
// release runs.
func (s *FailedLogErasureServer) ErasePrecedents(ctx context.Context, req *remediationv1.ErasePrecedentsRequest) (*remediationv1.FailedLogErasureResult, error) {
	caller, err := requestCaller(ctx)
	if err != nil {
		return nil, err
	}
	refs := make([]failedlogerasure.PrecedentRef, 0, len(req.GetPrecedents()))
	for _, p := range req.GetPrecedents() {
		refs = append(refs, failedlogerasure.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()})
	}
	res, err := s.svc.ErasePrecedents(ctx, caller, refs, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, s.failedLogErasureError("ErasePrecedents", err)
	}
	return resultToProto(res), nil
}

// requestCaller returns the tenant and the user id of the request, which the
// identity interceptor at the gRPC edge placed on ctx. A context that carries
// no tenant is refused with INTERNAL before anything is read: the server
// serving it was built without the interceptor, and no failed-log erasure acts for a
// tenant it guessed.
func requestCaller(ctx context.Context) (failedlogerasure.Caller, error) {
	tenantID := identity.TenantFromContext(ctx)
	if tenantID == "" {
		return failedlogerasure.Caller{}, status.Error(codes.Internal, "the request carries no tenant")
	}
	return failedlogerasure.Caller{TenantID: tenantID, UserID: identity.FromContext(ctx).UserID}, nil
}

// failedLogErasureError maps an error of the failed-log erasure service to its status: a request
// that names nothing valid is INVALID_ARGUMENT, a running round
// FAILED_PRECONDITION with the message that names it, and anything else is
// logged and INTERNAL, after which the same call may be sent again.
func (s *FailedLogErasureServer) failedLogErasureError(rpc string, err error) error {
	var running *failedlogerasure.RoundRunningError
	switch {
	case errors.Is(err, failedlogerasure.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.As(err, &running):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		s.logger.Error(rpc+" failed", "error", err)
		return status.Errorf(codes.Internal, "%s: %v", rpc, err)
	}
}

func resultToProto(r failedlogerasure.Result) *remediationv1.FailedLogErasureResult {
	return &remediationv1.FailedLogErasureResult{
		FailedLogCopies: r.FailedLogCopies,
		FailureMessages: r.FailureMessages,
		FailureLines:    r.FailureLines,
	}
}
