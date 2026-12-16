package grpc

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	"github.com/carolsimone/continuo/agent-remediation/service/erasure"
	"github.com/carolsimone/continuo/pkg/identity"
)

// ErasureService is the subset of erasure.Service the FailedLogErasure server
// calls.
type ErasureService interface {
	EraseTenant(ctx context.Context, caller erasure.Caller, tenantID, reason string, dryRun bool) (erasure.Result, error)
	ErasePrecedents(ctx context.Context, caller erasure.Caller, refs []erasure.PrecedentRef, reason string, dryRun bool) (erasure.Result, error)
}

var _ ErasureService = (*erasure.Service)(nil)

// ErasureServer implements remediationv1.FailedLogErasureServer: it reads the
// caller's tenant and user id that the identity interceptor placed on the
// request's context, hands the request to the erasure service and maps its
// errors to gRPC status codes.
type ErasureServer struct {
	remediationv1.UnimplementedFailedLogErasureServer
	svc    ErasureService
	logger *slog.Logger
}

// NewErasureServer returns an ErasureServer backed by svc. A nil logger logs
// to slog.Default().
func NewErasureServer(svc ErasureService, logger *slog.Logger) *ErasureServer {
	if logger == nil {
		logger = slog.Default()
	}
	return &ErasureServer{svc: svc, logger: logger}
}

// EraseTenant erases the failure text of the caller's tenant. INVALID_ARGUMENT
// for an empty reason or a tenant_id that is not the caller's,
// FAILED_PRECONDITION while a round of the tenant runs.
func (s *ErasureServer) EraseTenant(ctx context.Context, req *remediationv1.EraseTenantRequest) (*remediationv1.ErasureResult, error) {
	caller, err := requestCaller(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.svc.EraseTenant(ctx, caller, req.GetTenantId(), req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, s.erasureError("EraseTenant", err)
	}
	return resultToProto(res), nil
}

// ErasePrecedents erases the failure text of the named failure precedents.
// INVALID_ARGUMENT for an empty reason, no precedent or a precedent with no
// release or no node, FAILED_PRECONDITION while a round of a named
// release runs.
func (s *ErasureServer) ErasePrecedents(ctx context.Context, req *remediationv1.ErasePrecedentsRequest) (*remediationv1.ErasureResult, error) {
	caller, err := requestCaller(ctx)
	if err != nil {
		return nil, err
	}
	refs := make([]erasure.PrecedentRef, 0, len(req.GetPrecedents()))
	for _, p := range req.GetPrecedents() {
		refs = append(refs, erasure.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()})
	}
	res, err := s.svc.ErasePrecedents(ctx, caller, refs, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, s.erasureError("ErasePrecedents", err)
	}
	return resultToProto(res), nil
}

// requestCaller returns the tenant and the user id of the request, which the
// identity interceptor at the gRPC edge placed on ctx. A context that carries
// no tenant is refused with INTERNAL before anything is read: the server
// serving it was built without the interceptor, and no erasure acts for a
// tenant it guessed.
func requestCaller(ctx context.Context) (erasure.Caller, error) {
	tenantID := identity.TenantFromContext(ctx)
	if tenantID == "" {
		return erasure.Caller{}, status.Error(codes.Internal, "the request carries no tenant")
	}
	return erasure.Caller{TenantID: tenantID, UserID: identity.FromContext(ctx).UserID}, nil
}

// erasureError maps an error of the erasure service to its status: a request
// that names nothing valid is INVALID_ARGUMENT, a running round
// FAILED_PRECONDITION with the message that names it, and anything else is
// logged and INTERNAL, after which the same call may be sent again.
func (s *ErasureServer) erasureError(rpc string, err error) error {
	var running *erasure.RoundRunningError
	switch {
	case errors.Is(err, erasure.ErrInvalidArgument):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.As(err, &running):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		s.logger.Error(rpc+" failed", "error", err)
		return status.Errorf(codes.Internal, "%s: %v", rpc, err)
	}
}

func resultToProto(r erasure.Result) *remediationv1.ErasureResult {
	return &remediationv1.ErasureResult{
		FailedLogCopies: r.FailedLogCopies,
		FailureMessages: r.FailureMessages,
		FailureLines:    r.FailureLines,
	}
}
