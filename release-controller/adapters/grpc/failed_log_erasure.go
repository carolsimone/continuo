package grpc

import (
	"context"
	"errors"

	"github.com/carolsimone/continuo/pkg/identity"
	releasev1 "github.com/carolsimone/continuo/release-controller/api/release/v1"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// failedLogErasure serves release.v1.FailedLogErasure: it reads the caller's
// tenant and user id from the context the identity interceptor filled, and
// hands the request to the failed-log erasure handlers.
type failedLogErasure struct {
	releasev1.UnimplementedFailedLogErasureServer
	deps *handlers.Deps
}

func callerOf(ctx context.Context) handlers.FailedLogErasureCaller {
	return handlers.FailedLogErasureCaller{TenantID: identity.TenantFromContext(ctx), UserID: identity.FromContext(ctx).UserID}
}

// EraseTenant erases the failure text of every release check of the caller's
// tenant.
func (s *failedLogErasure) EraseTenant(ctx context.Context, req *releasev1.EraseTenantRequest) (*releasev1.FailedLogErasureResult, error) {
	res, err := handlers.EraseTenant(ctx, s.deps, handlers.EraseTenantInput{
		Caller: callerOf(ctx), TenantID: req.GetTenantId(), Reason: req.GetReason(), DryRun: req.GetDryRun(),
	})
	return failedLogErasureResponse(res, err)
}

// ErasePrecedents erases the failure text of the named failure precedents.
func (s *failedLogErasure) ErasePrecedents(ctx context.Context, req *releasev1.ErasePrecedentsRequest) (*releasev1.FailedLogErasureResult, error) {
	refs := make([]handlers.PrecedentRef, len(req.GetPrecedents()))
	for i, p := range req.GetPrecedents() {
		refs[i] = handlers.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()}
	}
	res, err := handlers.ErasePrecedents(ctx, s.deps, handlers.ErasePrecedentsInput{
		Caller: callerOf(ctx), Precedents: refs, Reason: req.GetReason(), DryRun: req.GetDryRun(),
	})
	return failedLogErasureResponse(res, err)
}

// failedLogErasureResponse answers a failed-log erasure: INVALID_ARGUMENT for a request the
// caller must correct, INTERNAL for any other failure, after which the same
// call may be sent again.
func failedLogErasureResponse(res handlers.FailedLogErasureResult, err error) (*releasev1.FailedLogErasureResult, error) {
	switch {
	case errors.Is(err, handlers.ErrInvalidFailedLogErasure):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case err != nil:
		return nil, status.Errorf(codes.Internal, "failed-log erasure: %v", err)
	}
	return &releasev1.FailedLogErasureResult{FailureMessages: res.FailureMessages}, nil
}
