// Package failedlogerasureservice is the gRPC edge of run.v1.FailedLogErasure. Each
// handler checks its request against the caller's tenant, parses its
// references, calls run-controller/service/failedlogerasure and maps the
// result and its refusals to the response and status codes; it holds no
// query and reaches no adapter.
package failedlogerasureservice

import (
	"context"
	"errors"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/carolsimone/continuo/run-controller/service/failedlogerasure"
)

// Eraser erases the failure text of a tenant's attempts: all of them, or
// the named ones.
type Eraser interface {
	EraseTenant(ctx context.Context, req failedlogerasure.TenantRequest) (failedlogerasure.Result, error)
	EraseAttempts(ctx context.Context, req failedlogerasure.AttemptsRequest) (failedlogerasure.Result, error)
}

var _ Eraser = (*failedlogerasure.Service)(nil)

// Server serves FailedLogErasure from an Eraser.
type Server struct {
	runv1.UnimplementedFailedLogErasureServer
	eraser Eraser
	logger *slog.Logger
}

var _ runv1.FailedLogErasureServer = (*Server)(nil)

// NewServer returns a Server that erases through eraser.
func NewServer(eraser Eraser, logger *slog.Logger) *Server {
	return &Server{eraser: eraser, logger: logger}
}

// EraseTenant erases the failure text of every attempt of the caller's
// tenant, which the request's tenant_id must name.
func (s *Server) EraseTenant(ctx context.Context, req *runv1.EraseTenantRequest) (*runv1.FailedLogErasureResult, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	if req.GetTenantId() != tenantID {
		return nil, status.Errorf(codes.InvalidArgument, "tenant_id %q is not the caller's tenant", req.GetTenantId())
	}
	res, err := s.eraser.EraseTenant(ctx, failedlogerasure.TenantRequest{
		TenantID: tenantID, Reason: req.GetReason(), DryRun: req.GetDryRun(), By: identity.FromContext(ctx).UserID,
	})
	if err != nil {
		return nil, s.failedLogErasureError("EraseTenant", err, "tenant_id", tenantID)
	}
	return result(res), nil
}

// EraseAttempts erases the failure text of each named attempt of the
// caller's tenant.
func (s *Server) EraseAttempts(ctx context.Context, req *runv1.EraseAttemptsRequest) (*runv1.FailedLogErasureResult, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	refs := make([]failuretext.AttemptRef, 0, len(req.GetAttempts()))
	for i, a := range req.GetAttempts() {
		taskID, err := uuid.Parse(a.GetTaskId())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "attempts[%d]: task_id %q is not a task id", i, a.GetTaskId())
		}
		refs = append(refs, failuretext.AttemptRef{TaskID: taskID, Attempt: a.GetAttempt()})
	}
	res, err := s.eraser.EraseAttempts(ctx, failedlogerasure.AttemptsRequest{
		TenantID: tenantID, Attempts: refs, Reason: req.GetReason(), DryRun: req.GetDryRun(), By: identity.FromContext(ctx).UserID,
	})
	if err != nil {
		return nil, s.failedLogErasureError("EraseAttempts", err, "tenant_id", tenantID)
	}
	return result(res), nil
}

func result(res failedlogerasure.Result) *runv1.FailedLogErasureResult {
	return &runv1.FailedLogErasureResult{FailureMessages: res.FailureMessages}
}

// requestTenant returns the tenant the request acts for, which the identity
// interceptor at the gRPC edge placed on ctx. A context that carries no
// tenant is refused with Internal before anything is read.
func requestTenant(ctx context.Context) (string, error) {
	tenantID := identity.TenantFromContext(ctx)
	if tenantID == "" {
		return "", status.Error(codes.Internal, "the request carries no tenant")
	}
	return tenantID, nil
}

// failedLogErasureError maps a failed-log erasure's error to its status: a request the
// failed-log erasure refuses as malformed is InvalidArgument, one refused because work
// has not ended is FailedPrecondition, both with the failed-log erasure's message; any
// other error is logged and Internal.
func (s *Server) failedLogErasureError(rpc string, err error, attrs ...any) error {
	switch {
	case errors.Is(err, failuretext.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, failuretext.ErrNotEnded):
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	s.logger.Error(rpc+" failed", append(attrs, "error", err)...)
	return status.Errorf(codes.Internal, "%s: %v", rpc, err)
}
