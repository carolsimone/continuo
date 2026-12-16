// Package failedlogerasure serves catalog's part of failed-log erasure: it removes the
// failure line and the log address of a tenant's failure precedents, every one
// of the tenant's or those a deletion request names, and marks each erased.
package failedlogerasure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/domain/repository"
)

// ErrInvalidRequest means the request names no reason, another tenant than
// the caller's, or a malformed failure precedent; nothing was erased.
var ErrInvalidRequest = errors.New("invalid failed-log erasure request")

// Request is what every failed-log erasure call carries beside what it names.
type Request struct {
	// TenantID is the caller's tenant, the only one a call erases.
	TenantID string
	// UserID is the caller, logged with the failed-log erasure.
	UserID string
	// Reason says why, such as the ticket of a deletion request; required.
	Reason string
	// DryRun counts what the call would erase and changes nothing.
	DryRun bool
}

// Service erases the failure text of failure precedents through the failed-log erasure
// repository and logs one line for each call that changed the graph.
type Service struct {
	repo   repository.PrecedentFailedLogErasureRepository
	now    func() time.Time
	logger *slog.Logger
}

// NewService returns a Service that erases through repo, stamps each failed-log erasure
// with now and logs to logger.
func NewService(repo repository.PrecedentFailedLogErasureRepository, now func() time.Time, logger *slog.Logger) *Service {
	return &Service{repo: repo, now: now, logger: logger}
}

// EraseTenant erases every failure precedent of req.TenantID. namedTenant is
// the tenant the request names, which must be the caller's own.
func (s *Service) EraseTenant(ctx context.Context, req Request, namedTenant string) (casebase.FailedLogErasureCounts, error) {
	if err := validate(req); err != nil {
		return casebase.FailedLogErasureCounts{}, err
	}
	if namedTenant != req.TenantID {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("%w: tenant_id %q is not the caller's tenant", ErrInvalidRequest, namedTenant)
	}
	got, err := s.repo.EraseTenant(ctx, req.TenantID, s.now(), req.DryRun)
	if err != nil {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("erase the failure precedents of tenant %q: %w", req.TenantID, err)
	}
	s.logFailedLogErasure(req, "tenant "+req.TenantID, got)
	return got, nil
}

// ErasePrecedents erases each failure precedent of req.TenantID that refs
// names; one the tenant does not hold is skipped, and one named twice counts
// once. A ref with an empty release or node id is malformed.
func (s *Service) ErasePrecedents(ctx context.Context, req Request, refs []casebase.PrecedentRef) (casebase.FailedLogErasureCounts, error) {
	if err := validate(req); err != nil {
		return casebase.FailedLogErasureCounts{}, err
	}
	if len(refs) == 0 {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("%w: no failure precedent is named", ErrInvalidRequest)
	}
	seen := make(map[casebase.PrecedentRef]struct{}, len(refs))
	unique := make([]casebase.PrecedentRef, 0, len(refs))
	named := make([]string, 0, len(refs))
	for _, ref := range refs {
		if strings.TrimSpace(ref.ReleaseID) == "" || strings.TrimSpace(ref.NodeID) == "" {
			return casebase.FailedLogErasureCounts{}, fmt.Errorf("%w: failure precedent %q names no release or no node", ErrInvalidRequest, ref.ReleaseID+"/"+ref.NodeID)
		}
		if _, dup := seen[ref]; dup {
			continue
		}
		seen[ref] = struct{}{}
		unique = append(unique, ref)
		named = append(named, ref.ReleaseID+"/"+ref.NodeID)
	}
	got, err := s.repo.ErasePrecedents(ctx, req.TenantID, unique, s.now(), req.DryRun)
	if err != nil {
		return casebase.FailedLogErasureCounts{}, fmt.Errorf("erase failure precedents of tenant %q: %w", req.TenantID, err)
	}
	s.logFailedLogErasure(req, "precedents "+strings.Join(named, ","), got)
	return got, nil
}

// validate refuses a request with no tenant or no reason.
func validate(req Request) error {
	if req.TenantID == "" {
		return fmt.Errorf("%w: the call carries no tenant", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.Reason) == "" {
		return fmt.Errorf("%w: reason is required", ErrInvalidRequest)
	}
	return nil
}

// logFailedLogErasure logs one line for a failed-log erasure that changed the graph: the
// tenant, what the call named, the counts, the reason and the caller. A dry
// run and a failed-log erasure that found nothing left to erase log nothing.
func (s *Service) logFailedLogErasure(req Request, named string, got casebase.FailedLogErasureCounts) {
	if req.DryRun || !got.Changed() {
		return
	}
	s.logger.Info("failed-log erasure",
		"tenant_id", req.TenantID,
		"named", named,
		"failed_log_copies", 0,
		"failure_messages", 0,
		"failure_lines", got.FailureLines,
		"precedents_erased", got.Erased,
		"reason", req.Reason,
		"user_id", req.UserID,
	)
}
