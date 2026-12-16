package grpc

import (
	"context"
	"errors"
	"log/slog"

	catalogv1 "github.com/carolsimone/continuo/catalog/api/catalog/v1"
	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure"
	"github.com/carolsimone/continuo/catalog/service/uow"
	"github.com/carolsimone/continuo/pkg/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// PrecedentEraser erases the failure text of a tenant's failure precedents.
// Satisfied by service/failedlogerasure.Service.
type PrecedentEraser interface {
	EraseTenant(ctx context.Context, req failedlogerasure.Request, namedTenant string) (casebase.FailedLogErasureCounts, error)
	ErasePrecedents(ctx context.Context, req failedlogerasure.Request, refs []casebase.PrecedentRef) (casebase.FailedLogErasureCounts, error)
}

// FailedLogErasureHandler implements the FailedLogErasure gRPC service. Every RPC
// erases under the tenant the identity interceptor placed on the request,
// and the caller's user id goes into the failed-log erasure's log line.
type FailedLogErasureHandler struct {
	catalogv1.UnimplementedFailedLogErasureServer
	eraser PrecedentEraser
	logger *slog.Logger
}

// NewFailedLogErasureHandler returns a FailedLogErasureHandler that erases through eraser.
func NewFailedLogErasureHandler(eraser PrecedentEraser, logger *slog.Logger) *FailedLogErasureHandler {
	return &FailedLogErasureHandler{eraser: eraser, logger: logger}
}

// EraseTenant erases the failure line and log address of every failure
// precedent of the caller's tenant, which req.tenant_id must name.
func (h *FailedLogErasureHandler) EraseTenant(ctx context.Context, req *catalogv1.EraseTenantRequest) (*catalogv1.FailedLogErasureResult, error) {
	r, err := failedLogErasureRequest(ctx, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, err
	}
	got, err := h.eraser.EraseTenant(ctx, r, req.GetTenantId())
	if err != nil {
		return nil, h.failedLogErasureStatus("EraseTenant", err)
	}
	return &catalogv1.FailedLogErasureResult{FailureLines: got.FailureLines}, nil
}

// ErasePrecedents erases the failure line and log address of each named
// failure precedent of the caller's tenant.
func (h *FailedLogErasureHandler) ErasePrecedents(ctx context.Context, req *catalogv1.ErasePrecedentsRequest) (*catalogv1.FailedLogErasureResult, error) {
	r, err := failedLogErasureRequest(ctx, req.GetReason(), req.GetDryRun())
	if err != nil {
		return nil, err
	}
	refs := make([]casebase.PrecedentRef, 0, len(req.GetPrecedents()))
	for _, p := range req.GetPrecedents() {
		refs = append(refs, casebase.PrecedentRef{ReleaseID: p.GetReleaseId(), NodeID: p.GetNodeId()})
	}
	got, err := h.eraser.ErasePrecedents(ctx, r, refs)
	if err != nil {
		return nil, h.failedLogErasureStatus("ErasePrecedents", err)
	}
	return &catalogv1.FailedLogErasureResult{FailureLines: got.FailureLines}, nil
}

// failedLogErasureRequest builds the service request from the call's tenant, its
// caller and the request's reason and dry_run.
func failedLogErasureRequest(ctx context.Context, reason string, dryRun bool) (failedlogerasure.Request, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return failedlogerasure.Request{}, err
	}
	return failedlogerasure.Request{
		TenantID: tenantID,
		UserID:   identity.FromContext(ctx).UserID,
		Reason:   reason,
		DryRun:   dryRun,
	}, nil
}

// failedLogErasureStatus maps a failed-log erasure error to its gRPC status: INVALID_ARGUMENT for
// a request the service refused, FAILED_PRECONDITION while a backup or a
// restore holds the tenant's lease, INTERNAL otherwise.
func (h *FailedLogErasureHandler) failedLogErasureStatus(rpc string, err error) error {
	switch {
	case errors.Is(err, failedlogerasure.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, uow.ErrWritesPaused):
		return status.Error(codes.FailedPrecondition, "a backup or a restore of the tenant's graph is running; erase again when it ends")
	default:
		h.logger.Error(rpc+" failed", "error", err)
		return status.Errorf(codes.Internal, "%s: %v", rpc, err)
	}
}
