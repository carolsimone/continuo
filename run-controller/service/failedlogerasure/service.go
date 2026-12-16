// Package failedlogerasure is run-controller's part of failed-log
// erasure: it removes, for good, the failure text run-controller keeps of
// attempts (each attempt's failure message and the addresses of its log and
// its result block), of every attempt of a tenant or of named attempts, at an
// admin's request. Each call names the tenant it acts for and touches only
// that tenant's attempts.
package failedlogerasure

import (
	"context"
	"fmt"
	"log/slog"
	"slices"

	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// DefaultBatchSize is how many attempts one transaction of a failed-log erasure
// changes at most.
const DefaultBatchSize = 500

// shownRuns is how many runs that have not ended a tenant's refusal names.
const shownRuns = 20

// TenantRequest asks to erase the failure text of every attempt of a tenant.
type TenantRequest struct {
	TenantID string
	// Reason says why, such as the ticket of a deletion request.
	Reason string
	// DryRun checks and counts, and changes nothing.
	DryRun bool
	// By is the user id of the admin who asked.
	By string
}

// AttemptsRequest asks to erase the failure text of named attempts of a
// tenant.
type AttemptsRequest struct {
	TenantID string
	Attempts []failuretext.AttemptRef
	// Reason says why, such as the ticket of a deletion request.
	Reason string
	// DryRun checks and counts, and changes nothing.
	DryRun bool
	// By is the user id of the admin who asked.
	By string
}

// Result counts the failure messages a failed-log erasure removed, or with DryRun
// would remove: the attempts that held any failure text before it. An
// attempt already erased counts no more.
type Result struct {
	FailureMessages int64
}

// Service erases the failure text of attempts through the unit of work, one
// transaction per batch of at most batchSize attempts.
type Service struct {
	newUoW    func() uow.UnitOfWork
	batchSize int
	logger    *slog.Logger
}

// New returns a Service that reads and writes through the units of work
// newUoW builds, changing at most batchSize attempts per transaction, and
// logs one line per failed-log erasure that changed something on logger.
func New(newUoW func() uow.UnitOfWork, batchSize int, logger *slog.Logger) *Service {
	return &Service{newUoW: newUoW, batchSize: max(batchSize, 1), logger: logger}
}

// EraseTenant erases the failure text of every attempt of req.TenantID. It
// returns failuretext.ErrInvalid for an empty reason and an
// *failuretext.RunsNotEndedError, before it changes anything, while a run of the
// tenant has not ended. The attempts are changed in batches, each in its own
// transaction, so a failed-log erasure that fails part way keeps the batches it
// committed, and the same call sent again finishes it.
func (s *Service) EraseTenant(ctx context.Context, req TenantRequest) (Result, error) {
	reason, err := failuretext.Reason(req.Reason)
	if err != nil {
		return Result{}, err
	}
	repo := s.newUoW().FailureTexts()
	open, err := repo.UnendedRuns(ctx, req.TenantID, shownRuns+1)
	if err != nil {
		return Result{}, fmt.Errorf("erase tenant %s: %w", req.TenantID, err)
	}
	if len(open) > 0 {
		return Result{}, &failuretext.RunsNotEndedError{
			TenantID: req.TenantID, RunIDs: open[:min(len(open), shownRuns)], More: len(open) > shownRuns,
		}
	}
	if req.DryRun {
		n, err := repo.CountHoldingFailureText(ctx, req.TenantID)
		if err != nil {
			return Result{}, fmt.Errorf("erase tenant %s: %w", req.TenantID, err)
		}
		return Result{FailureMessages: n}, nil
	}

	var total int64
	u := s.newUoW()
	for {
		n, err := s.inTransaction(ctx, u, func() (int64, error) {
			return u.FailureTexts().EraseTenantBatch(ctx, req.TenantID, s.batchSize)
		})
		total += n
		if err != nil {
			s.logFailedLogErasure(req.TenantID, "tenant", nil, total, reason, req.By, err)
			return Result{}, fmt.Errorf("erase tenant %s after %d attempts: %w", req.TenantID, total, err)
		}
		if n < int64(s.batchSize) {
			break
		}
	}
	s.logFailedLogErasure(req.TenantID, "tenant", nil, total, reason, req.By, nil)
	return Result{FailureMessages: total}, nil
}

// EraseAttempts erases the failure text of each attempt req names that
// req.TenantID holds; an attempt it does not hold is skipped. It returns
// failuretext.ErrInvalid for an empty reason or a malformed reference, and an
// *failuretext.AttemptsNotEndedError, before it changes anything, when a named
// attempt has not ended.
func (s *Service) EraseAttempts(ctx context.Context, req AttemptsRequest) (Result, error) {
	reason, err := failuretext.Reason(req.Reason)
	if err != nil {
		return Result{}, err
	}
	refs, err := failuretext.NamedAttempts(req.Attempts)
	if err != nil {
		return Result{}, err
	}
	repo := s.newUoW().FailureTexts()
	var states []failuretext.AttemptState
	for chunk := range slices.Chunk(refs, s.batchSize) {
		found, err := repo.FindAttempts(ctx, req.TenantID, chunk)
		if err != nil {
			return Result{}, fmt.Errorf("erase attempts of tenant %s: %w", req.TenantID, err)
		}
		states = append(states, found...)
	}
	if err := failuretext.CheckEnded(states); err != nil {
		return Result{}, err
	}
	holding := failuretext.HoldingFailureText(states)
	if req.DryRun {
		return Result{FailureMessages: int64(len(holding))}, nil
	}

	var total int64
	u := s.newUoW()
	for chunk := range slices.Chunk(holding, s.batchSize) {
		n, err := s.inTransaction(ctx, u, func() (int64, error) {
			return u.FailureTexts().EraseAttempts(ctx, req.TenantID, chunk)
		})
		total += n
		if err != nil {
			s.logFailedLogErasure(req.TenantID, "attempts", refs, total, reason, req.By, err)
			return Result{}, fmt.Errorf("erase attempts of tenant %s after %d attempts: %w", req.TenantID, total, err)
		}
	}
	s.logFailedLogErasure(req.TenantID, "attempts", refs, total, reason, req.By, nil)
	return Result{FailureMessages: total}, nil
}

// inTransaction runs write in a transaction of u and commits it, and returns
// what write counted once it committed; 0 when it did not.
func (s *Service) inTransaction(ctx context.Context, u uow.UnitOfWork, write func() (int64, error)) (int64, error) {
	if err := u.Begin(ctx); err != nil {
		return 0, err
	}
	defer func() { _ = u.Rollback() }()
	n, err := write()
	if err != nil {
		return 0, err
	}
	if err := u.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

// logFailedLogErasure logs the one line of a failed-log erasure that changed
// something or that an error stopped: the tenant, what it named, the counts of
// what it erased, the reason, who asked and, with failed set, the error that
// stopped it. A failed-log erasure that changed nothing and stopped on nothing
// logs nothing.
func (s *Service) logFailedLogErasure(tenantID, scope string, refs []failuretext.AttemptRef, erased int64, reason, by string, failed error) {
	if erased == 0 && failed == nil {
		return
	}
	named := []string{scope + " " + tenantID}
	if refs != nil {
		named = make([]string, 0, len(refs))
		for _, r := range refs {
			named = append(named, r.String())
		}
	}
	attrs := []any{"tenant_id", tenantID, "named", named, "failed_log_copies", 0, "failure_messages", erased,
		"failure_lines", 0, "reason", reason, "user_id", by}
	if failed != nil {
		attrs = append(attrs, "stopped_by", failed.Error())
	}
	s.logger.Info("failed-log erasure", attrs...)
}
