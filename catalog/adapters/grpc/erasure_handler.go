package grpc

import (
	"context"
	"errors"
	"log/slog"

	catalogv1 "github.com/carolsimone/continuo/catalog/api/catalog/v1"
	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/erasure"
	"github.com/carolsimone/continuo/catalog/service/uow"
	"github.com/carolsimone/continuo/pkg/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PrecedentEraser erases the failure text of a tenant's failure precedents.
// Satisfied by service/erasure.Service.
type PrecedentEraser interface {
	EraseTenant(ctx context.Context, req erasure.Request, namedTenant string) (casebase.Erasure, error)
	ErasePrecedents(ctx context.Context, req erasure.Request, refs []casebase.PrecedentRef) (casebase.Erasure, error)
}

// ErasureHandler implements the FailedLogErasure gRPC service. Every RPC
// erases under the tenant the identity interceptor placed on the request,
// and the caller's user id goes into the erasure's log line.
type ErasureHandler struct {
	catalogv1.UnimplementedFailedLogErasureServer
	eraser PrecedentEraser
	logger *slog.Logger
}

// NewErasureHandler returns an ErasureHandler that erases through eraser.
func NewErasureHandler(eraser PrecedentEraser, logger *slog.Logger) *ErasureHandler {
	return &ErasureHandler{eraser: eraser, logger: logger}
}

// EraseTenant erases the failure line and log address of every failure
// precedent of the caller's tenant, which req.tenant_id must name.
func (h *ErasureHandler) EraseTenant(ctx context.Context, req *catalogv1.EraseTenantRequest) (*catalogv1.ErasureResult, error) {
	r, err := erasureRequest(ctx, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, err
	}
	got, err := h.eraser.EraseTenant(ctx, r, req.GetTenantId())
	if err != nil {
		return nil, h.erasureStatus("EraseTenant", err)
	}
	return &catalogv1.ErasureResult{FailureLines: got.FailureLines}, nil
}

// ErasePrecedents erases the failure line and log address of each named
// failure precedent of the caller's tenant.
func (h *ErasureHandler) ErasePrecedents(ctx context.Context, req *catalogv1.ErasePrecedentsRequest) (*catalogv1.ErasureResult, error) {
	r, err := erasureRequest(ctx, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, err
	}
	refs := make([]casebase.PrecedentRef, 0, len(req.GetPrecedents()))
	for _, p := range req.GetPrecedents() {
		refs = append(refs, casebase.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()})
	}
	got, err := h.eraser.ErasePrecedents(ctx, r, refs)
	if err != nil {
		return nil, h.erasureStatus("ErasePrecedents", err)
	}
	return &catalogv1.ErasureResult{FailureLines: got.FailureLines}, nil
}

// erasureRequest builds the service request from the call's tenant, its
// caller and the request's reason and dry_run.
func erasureRequest(ctx context.Context, reason string, dryRun bool) (erasure.Request, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return erasure.Request{}, err
	}
	return erasure.Request{
		TenantID: tenantID,
		UserID:   identity.FromContext(ctx).UserID,
		Reason:   reason,
		DryRun:   dryRun,
	}, nil
}

// erasureStatus maps an erasure error to its gRPC status: INVALID_ARGUMENT for
// a request the service refused, FAILED_PRECONDITION while a backup or a
// restore holds the tenant's lease, INTERNAL otherwise.
func (h *ErasureHandler) erasureStatus(rpc string, err error) error {
	switch {
	case errors.Is(err, erasure.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, uow.ErrWritesPaused):
		return status.Error(codes.FailedPrecondition, "a backup or a restore of the tenant's graph is running; erase again when it ends")
	default:
		h.logger.Error(rpc+" failed", "error", err)
		return status.Errorf(codes.Internal, "%s: %v", rpc, err)
	}
}
