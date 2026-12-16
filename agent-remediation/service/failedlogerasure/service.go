// Package failed-log erasure is failed-log erasure in agent-remediation: it removes, for
// good, the failure text the component keeps of a tenant, or of named failure
// precedents. Of each fix row it blanks the failing nodes' failure lines in its
// stored heal trigger, the messages of its node outcomes, its verify error and
// the errors of its release checks, keeping the row. It deletes the tenant's
// ended rounds (or the named releases' ones) with their tries,
// clusters and steps, whose journals hold failure text and dbt log lines, and
// refuses while one of them is still running.
package failedlogerasure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	"github.com/carolsimone/continuo/pkg/events"
)

// ErrInvalidArgument is wrapped by every error a request that names nothing
// valid to erase gets: an empty reason, a tenant other than the caller's, no
// precedent, or a precedent with no release or no node.
var ErrInvalidArgument = errors.New("invalid failed-log request to erase a person's data")

// RoundRunningError refuses a failed-log erasure while a round it would
// delete is still running: the round's runner writes its journal and its fix
// rows until it ends, so a failed-log erasure then would leave the text it writes after.
type RoundRunningError struct {
	ReleaseID string
	Round     int
}

func (e *RoundRunningError) Error() string {
	return fmt.Sprintf("round %d of release %s is still being remediated; erase again once it has ended", e.Round, e.ReleaseID)
}

// Caller is who asks for a failed-log erasure: the tenant the call acts for and the user
// id it carries.
type Caller struct {
	TenantID string
	UserID   string
}

// PrecedentRef names one failure precedent: the rejected release and the node
// that failed in it.
type PrecedentRef struct {
	ReleaseID string
	NodeID    string
}

func (p PrecedentRef) String() string { return p.ReleaseID + "/" + p.NodeID }

// Result counts what a failed-log erasure removed, or with a dry run would remove.
// FailureLines counts the failure lines of stored heal triggers and the
// messages of node outcomes. FailureMessages counts verify errors, release
// check errors and deleted rounds. This component keeps no
// failed-log copy, so FailedLogCopies is always zero.
type Result struct {
	FailedLogCopies int64
	FailureMessages int64
	FailureLines    int64
}

func (r Result) isZero() bool { return r == Result{} }

// defaultBatch is how many fix rows one transaction rewrites, and how many
// rounds one delete removes.
const defaultBatch = 100

// Deps holds the service's collaborators.
type Deps struct {
	// NewUoW opens the transaction that rewrites one batch of fix rows.
	NewUoW func() uow.UnitOfWork
	// Remediations is the remediation repository bound to the database.
	Remediations repository.RemediationRepository
	Logger       *slog.Logger
	// Batch is how many rows one transaction or delete handles; 0 is 100.
	Batch int
}

// Service runs failed-log failedlogerasure.
type Service struct {
	newUoW       func() uow.UnitOfWork
	remediations repository.RemediationRepository
	logger       *slog.Logger
	batch        int
}

// New builds the service. A nil logger logs to slog.Default().
func New(d Deps) *Service {
	s := &Service{newUoW: d.NewUoW, remediations: d.Remediations, logger: d.Logger, batch: d.Batch}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.batch <= 0 {
		s.batch = defaultBatch
	}
	return s
}

// EraseTenant erases the failure text of every fix of the caller's tenant and
// deletes the tenant's ended rounds. tenantID must be the
// caller's tenant. It is refused with a *RoundRunningError while a round of
// the tenant runs. With dryRun set it changes nothing and counts what it would
// erase.
func (s *Service) EraseTenant(ctx context.Context, caller Caller, tenantID, reason string, dryRun bool) (Result, error) {
	if err := validReason(reason); err != nil {
		return Result{}, err
	}
	if tenantID != caller.TenantID {
		return Result{}, fmt.Errorf("%w: tenant %q is not the tenant of the call, %q", ErrInvalidArgument, tenantID, caller.TenantID)
	}
	if err := s.refuseWhileRunning(ctx, caller.TenantID, ""); err != nil {
		return Result{}, err
	}
	named := []string{"tenant " + tenantID}
	var res Result
	if ownsFixes(caller.TenantID) {
		erased, err := s.eraseFixes(ctx, "", fix.FailureText.EraseAll, dryRun)
		res = addErased(res, erased)
		if err != nil {
			s.logFailedLogErasure(dryRun, caller, named, reason, res, err)
			return res, err
		}
	}
	rounds, err := s.deleteRounds(ctx, caller.TenantID, "", dryRun)
	res.FailureMessages += rounds
	s.logFailedLogErasure(dryRun, caller, named, reason, res, err)
	return res, err
}

// ErasePrecedents erases, of each named failure precedent, the node's failure
// text in the fixes of its release (the failure line in their stored heal
// trigger and the node's outcome message), the verify error and release check
// errors of those fixes, and deletes the release's ended rounds.
// It is refused with a *RoundRunningError, before it changes anything, while a
// round of a named release runs. With dryRun set it changes nothing and counts
// what it would erase.
func (s *Service) ErasePrecedents(ctx context.Context, caller Caller, refs []PrecedentRef, reason string, dryRun bool) (Result, error) {
	if err := validReason(reason); err != nil {
		return Result{}, err
	}
	if len(refs) == 0 {
		return Result{}, fmt.Errorf("%w: name at least one failure precedent", ErrInvalidArgument)
	}
	nodesOf := map[string][]string{}
	named := make([]string, 0, len(refs))
	for i, ref := range refs {
		if strings.TrimSpace(ref.ReleaseID) == "" || strings.TrimSpace(ref.NodeID) == "" {
			return Result{}, fmt.Errorf("%w: precedent %d needs a release and a node", ErrInvalidArgument, i+1)
		}
		if !slices.Contains(nodesOf[ref.ReleaseID], ref.NodeID) {
			nodesOf[ref.ReleaseID] = append(nodesOf[ref.ReleaseID], ref.NodeID)
		}
		named = append(named, ref.String())
	}
	releases := make([]string, 0, len(nodesOf))
	for release := range nodesOf {
		releases = append(releases, release)
	}
	slices.Sort(releases)
	for _, release := range releases {
		if err := s.refuseWhileRunning(ctx, caller.TenantID, release); err != nil {
			return Result{}, err
		}
	}
	var res Result
	for _, release := range releases {
		if ownsFixes(caller.TenantID) {
			nodes := nodesOf[release]
			erased, err := s.eraseFixes(ctx, release, func(t fix.FailureText) (fix.FailureText, fix.Erased) {
				return t.EraseNodes(nodes)
			}, dryRun)
			res = addErased(res, erased)
			if err != nil {
				s.logFailedLogErasure(dryRun, caller, named, reason, res, err)
				return res, err
			}
		}
		rounds, err := s.deleteRounds(ctx, caller.TenantID, release, dryRun)
		res.FailureMessages += rounds
		if err != nil {
			s.logFailedLogErasure(dryRun, caller, named, reason, res, err)
			return res, err
		}
	}
	s.logFailedLogErasure(dryRun, caller, named, reason, res, nil)
	return res, nil
}

func validReason(reason string) error {
	if strings.TrimSpace(reason) == "" {
		return fmt.Errorf("%w: say why, such as the ticket of the request to erase a person's data", ErrInvalidArgument)
	}
	return nil
}

// ownsFixes reports whether the tenant's fixes are in the fix table: it has no
// tenant column and holds the install's one tenant, the default tenant.
func ownsFixes(tenantID string) bool {
	return tenantID == events.DefaultTenantID
}

func addErased(r Result, e fix.Erased) Result {
	r.FailureLines += e.FailureLines
	r.FailureMessages += e.FailureMessages
	return r
}

// refuseWhileRunning returns a *RoundRunningError naming the oldest running
// round of the tenant, of its release releaseID when that is not empty.
func (s *Service) refuseWhileRunning(ctx context.Context, tenantID, releaseID string) error {
	running, found, err := s.remediations.FindRunning(ctx, tenantID, releaseID)
	if err != nil {
		return fmt.Errorf("look for a running remediation: %w", err)
	}
	if found {
		return &RoundRunningError{ReleaseID: running.ReleaseID, Round: running.Round}
	}
	return nil
}

// eraseFixes rewrites the failure text of the fix rows of releaseID (of every
// release when it is empty) with erase, one batch of rows per transaction, and
// counts what it erased. With dryRun set it counts and rolls each transaction
// back.
func (s *Service) eraseFixes(ctx context.Context, releaseID string, erase func(fix.FailureText) (fix.FailureText, fix.Erased), dryRun bool) (fix.Erased, error) {
	var total fix.Erased
	after := ""
	for {
		page, erased, err := s.eraseFixBatch(ctx, releaseID, after, erase, dryRun)
		if err != nil {
			return total, err
		}
		total = total.Plus(erased)
		if len(page) < s.batch {
			return total, nil
		}
		after = page[len(page)-1].FixID
	}
}

func (s *Service) eraseFixBatch(ctx context.Context, releaseID, after string, erase func(fix.FailureText) (fix.FailureText, fix.Erased), dryRun bool) ([]fix.FailureText, fix.Erased, error) {
	u := s.newUoW()
	if err := u.Begin(ctx); err != nil {
		return nil, fix.Erased{}, fmt.Errorf("begin erasing fixes: %w", err)
	}
	defer func() { _ = u.Rollback() }()
	repo := u.FailureTextRepo()
	page, err := repo.ListFailureText(ctx, repository.FailureTextFilter{ReleaseID: releaseID, After: after, Limit: s.batch})
	if err != nil {
		return nil, fix.Erased{}, err
	}
	var total fix.Erased
	for _, text := range page {
		next, erased := erase(text)
		if erased.IsZero() {
			continue
		}
		total = total.Plus(erased)
		if dryRun {
			continue
		}
		if err := repo.SaveFailureText(ctx, next); err != nil {
			return nil, fix.Erased{}, err
		}
	}
	if dryRun {
		return page, total, nil
	}
	if err := u.Commit(); err != nil {
		return nil, fix.Erased{}, fmt.Errorf("commit erasing fixes: %w", err)
	}
	return page, total, nil
}

// deleteRounds deletes the ended rounds of the tenant, of its
// release releaseID when that is not empty, one batch per delete, and returns
// how many it deleted. With dryRun set it counts them instead.
func (s *Service) deleteRounds(ctx context.Context, tenantID, releaseID string, dryRun bool) (int64, error) {
	if dryRun {
		n, err := s.remediations.CountFinished(ctx, tenantID, releaseID)
		if err != nil {
			return 0, fmt.Errorf("count the ended rounds: %w", err)
		}
		return n, nil
	}
	var total int64
	for {
		n, err := s.remediations.DeleteFinished(ctx, tenantID, releaseID, s.batch)
		if err != nil {
			return total, fmt.Errorf("delete the ended rounds: %w", err)
		}
		total += n
		if n < int64(s.batch) {
			return total, nil
		}
	}
}

// logFailedLogErasure logs one line for a failed-log erasure that changed something or that
// stoppedBy stopped: the tenant, what was named, the counts of what it erased,
// the reason, the caller's user id and the error that stopped it.
func (s *Service) logFailedLogErasure(dryRun bool, caller Caller, named []string, reason string, res Result, stoppedBy error) {
	if dryRun || (res.isZero() && stoppedBy == nil) {
		return
	}
	attrs := []any{
		"tenant", caller.TenantID,
		"named", named,
		"failed_log_copies", res.FailedLogCopies,
		"failure_messages", res.FailureMessages,
		"failure_lines", res.FailureLines,
		"reason", reason,
		"user_id", caller.UserID,
	}
	if stoppedBy != nil {
		attrs = append(attrs, "stopped_by", stoppedBy.Error())
	}
	s.logger.Info("failed-log erasure", attrs...)
}
