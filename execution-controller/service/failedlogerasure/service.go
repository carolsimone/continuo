// Package failedlogerasure is execution-controller's part of failed-log erasure: the
// permanent removal, at an admin's request, of the failed-log copies and
// result blocks it keeps in object storage and of the failure text on its
// deployments, for a whole tenant or for the attempts and failure precedents
// a deletion request names.
//
// Each call works on the tenant the caller's identity carries. It deletes a
// deployment's objects first and then saves the row without its failure
// text, one deployment after the other, holding no transaction across the
// deletes, so a call that stopped halfway is finished by the same call sent
// again; a deployment already erased is counted no more.
package failedlogerasure

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/identity"
)

// ErrInvalidRequest wraps the refusal of a call that is not well formed: no
// tenant on the call, a tenant that is not the caller's, an empty reason, an
// empty list or a malformed reference.
var ErrInvalidRequest = errors.New("invalid failed-log erasure request")

// ErrStillRunning wraps the refusal of a failed-log erasure while something it would
// erase can still be given failure text: a connected worker of the tenant,
// or a deployment that has not ended. Its message names them.
var ErrStillRunning = errors.New("the failed-log erasure is refused while work of it still runs")

// LogMessage is the message of the line each failed-log erasure logs when it
// changed something or an error stopped it.
const LogMessage = "failed-log erasure"

// DefaultPageSize is how many deployments a tenant's failed-log erasure reads at once.
const DefaultPageSize = 100

// openNamed is how many deployments that have not ended a tenant's refusal
// names at most.
const openNamed = 5

// Request is what every failed-log erasure call carries: why (required) and whether it
// only counts.
type Request struct {
	// Reason says why, such as the ticket of a deletion request.
	Reason string
	// DryRun makes the call run its checks and count, changing nothing.
	DryRun bool
}

// AttemptRef names one attempt: its task and its number, 0 for the task's
// first try.
type AttemptRef struct {
	TaskID  string
	Attempt int
}

// PrecedentRef names one failure precedent: the rejected release and the
// node that failed in it, as catalog names it (a dbt node's unique id, or a
// compile's project).
type PrecedentRef struct {
	ReleaseID string
	NodeID    string
}

// Result counts what a call erased, or with DryRun would erase.
type Result struct {
	// FailedLogCopies counts the failed-log copy addresses whose object was
	// deleted (an object already gone counts too).
	FailedLogCopies int64
	// FailureMessages counts the deployments that kept a failure message.
	FailureMessages int64
	// DeploymentsErased counts the deployments whose row lost its failure
	// text, a failure message, a log address or a result block address.
	DeploymentsErased int64
}

// Deps is what the service works with.
type Deps struct {
	Store   ports.FailedLogErasureStore
	Objects ports.FailedLogObjects
	Logger  *slog.Logger
	// PageSize is how many deployments a tenant's failed-log erasure reads at once;
	// DefaultPageSize when 0.
	PageSize int
}

// Service erases failed-log copies and failure text.
type Service struct {
	deps Deps
}

// New builds the service.
func New(deps Deps) *Service {
	if deps.PageSize <= 0 {
		deps.PageSize = DefaultPageSize
	}
	return &Service{deps: deps}
}

// EraseTenant erases the failure text of every deployment of tenantID, which
// must be the caller's tenant. It is refused (ErrStillRunning) while a worker
// of the tenant is connected or a deployment of it has not ended.
func (s *Service) EraseTenant(ctx context.Context, tenantID string, req Request) (Result, error) {
	tenant, err := callerTenant(ctx, req)
	if err != nil {
		return Result{}, err
	}
	if tenantID != tenant {
		return Result{}, fmt.Errorf("%w: tenant %q is not the caller's tenant %q", ErrInvalidRequest, tenantID, tenant)
	}
	workers, err := s.deps.Store.ConnectedWorkers(ctx, tenant)
	if err != nil {
		return Result{}, err
	}
	open, err := s.deps.Store.OpenOfTenant(ctx, tenant, openNamed)
	if err != nil {
		return Result{}, err
	}
	var running []string
	for _, w := range workers {
		running = append(running, "worker "+w+" is connected")
	}
	for _, d := range open {
		running = append(running, describe(d))
	}
	if len(running) > 0 {
		return Result{}, fmt.Errorf("%w: %s", ErrStillRunning, strings.Join(running, "; "))
	}
	var total Result
	after := uuid.Nil
	for {
		page, err := s.deps.Store.PageOfTenant(ctx, tenant, after, s.deps.PageSize)
		if err != nil {
			s.logFailedLogErasure(ctx, tenant, "tenant", nil, req, total, err)
			return total, err
		}
		if len(page) == 0 {
			break
		}
		// A deployment created since the check has not ended: it is left
		// out, and a later call is refused until it ends.
		var ended []*model.Deployment
		for _, d := range page {
			if d.Ended() {
				ended = append(ended, d)
			}
		}
		n, err := s.erase(ctx, ended, req.DryRun)
		total = add(total, n)
		if err != nil {
			s.logFailedLogErasure(ctx, tenant, "tenant", nil, req, total, err)
			return total, err
		}
		after = page[len(page)-1].ID()
	}
	s.logFailedLogErasure(ctx, tenant, "tenant", nil, req, total, nil)
	return total, nil
}

// EraseAttempts erases the failure text of each named production attempt of
// the caller's tenant. An attempt it does not hold is skipped; a named one
// that has not ended refuses the call (ErrStillRunning) before anything is
// erased.
func (s *Service) EraseAttempts(ctx context.Context, refs []AttemptRef, req Request) (Result, error) {
	tenant, err := callerTenant(ctx, req)
	if err != nil {
		return Result{}, err
	}
	if len(refs) == 0 {
		return Result{}, fmt.Errorf("%w: no attempt named", ErrInvalidRequest)
	}
	taskIDs := make([]uuid.UUID, len(refs))
	named := make([]string, len(refs))
	for i, r := range refs {
		id, err := uuid.Parse(r.TaskID)
		if err != nil {
			return Result{}, fmt.Errorf("%w: the task id %q is no id", ErrInvalidRequest, r.TaskID)
		}
		if r.Attempt < 0 {
			return Result{}, fmt.Errorf("%w: attempt %d of task %s: an attempt number is 0 or more", ErrInvalidRequest, r.Attempt, r.TaskID)
		}
		taskIDs[i], named[i] = id, fmt.Sprintf("%s/%d", id, r.Attempt)
	}
	var found []*model.Deployment
	for i, r := range refs {
		d, ok, err := s.deps.Store.AttemptOfTenant(ctx, tenant, taskIDs[i], r.Attempt)
		if err != nil {
			return Result{}, err
		}
		if ok {
			found = append(found, d)
		}
	}
	return s.eraseNamed(ctx, tenant, "attempts", named, found, req)
}

// ErasePrecedents erases the failure text of the release check leg nodes of
// each named failure precedent of the caller's tenant: every leg deployment
// of the node in the release. A precedent it holds nothing of is skipped; a
// leg node that has not ended refuses the call (ErrStillRunning) before
// anything is erased.
func (s *Service) ErasePrecedents(ctx context.Context, refs []PrecedentRef, req Request) (Result, error) {
	tenant, err := callerTenant(ctx, req)
	if err != nil {
		return Result{}, err
	}
	if len(refs) == 0 {
		return Result{}, fmt.Errorf("%w: no failure precedent named", ErrInvalidRequest)
	}
	named := make([]string, len(refs))
	for i, r := range refs {
		if strings.TrimSpace(r.ReleaseID) == "" || strings.TrimSpace(r.NodeID) == "" {
			return Result{}, fmt.Errorf("%w: a failure precedent names its release and its node, not %q/%q", ErrInvalidRequest, r.ReleaseID, r.NodeID)
		}
		named[i] = r.ReleaseID + "/" + r.NodeID
	}
	var found []*model.Deployment
	for _, r := range refs {
		legs, err := s.deps.Store.LegsOfReleaseNode(ctx, tenant, r.ReleaseID, r.NodeID)
		if err != nil {
			return Result{}, err
		}
		found = append(found, legs...)
	}
	return s.eraseNamed(ctx, tenant, "precedents", named, found, req)
}

// eraseNamed erases found, each deployment once, once every one of them has
// ended, and logs the failed-log erasure under kind and named.
func (s *Service) eraseNamed(ctx context.Context, tenant, kind string, named []string, found []*model.Deployment, req Request) (Result, error) {
	seen := map[uuid.UUID]bool{}
	var unique []*model.Deployment
	var running []string
	for _, d := range found {
		if seen[d.ID()] {
			continue
		}
		seen[d.ID()] = true
		unique = append(unique, d)
		if !d.Ended() {
			running = append(running, describe(d))
		}
	}
	if len(running) > 0 {
		return Result{}, fmt.Errorf("%w: %s", ErrStillRunning, strings.Join(running, "; "))
	}
	total, err := s.erase(ctx, unique, req.DryRun)
	s.logFailedLogErasure(ctx, tenant, kind, named, req, total, err)
	return total, err
}

// erase erases the failure text of each deployment of ds, which have all
// ended: it deletes the objects its addresses name, then saves the row
// without its failure text. With dryRun it only counts.
func (s *Service) erase(ctx context.Context, ds []*model.Deployment, dryRun bool) (Result, error) {
	var total Result
	for _, d := range ds {
		text := d.FailureText()
		if text.Empty() {
			continue
		}
		// A copy counts as soon as its delete succeeds, so a call that stops
		// later in the deployment still reports it; the failure message and
		// the deployment count once its row is saved.
		for _, addr := range text.Logs {
			deleted, err := s.deleteObject(ctx, d, addr, dryRun)
			if err != nil {
				return total, err
			}
			if deleted {
				total.FailedLogCopies++
			}
		}
		for _, addr := range text.ResultBlocks {
			if _, err := s.deleteObject(ctx, d, addr, dryRun); err != nil {
				return total, err
			}
		}
		if !dryRun {
			if _, err := d.EraseFailureText(); err != nil {
				return total, err
			}
			if err := s.deps.Store.SaveErased(ctx, d); err != nil {
				return total, err
			}
		}
		if text.Message {
			total.FailureMessages++
		}
		total.DeploymentsErased++
	}
	return total, nil
}

// deleteObject deletes the object at addr, which deployment d names, and
// reports whether it did; with dryRun it deletes nothing and reports whether
// it would. An address that names no object is logged and skipped: the row
// loses it all the same.
func (s *Service) deleteObject(ctx context.Context, d *model.Deployment, addr string, dryRun bool) (bool, error) {
	if dryRun {
		return s.deps.Objects.Validate(addr) == nil, nil
	}
	err := s.deps.Objects.Delete(ctx, addr)
	if errors.Is(err, ports.ErrInvalidObjectAddress) {
		s.deps.Logger.Warn("A deployment names an object address that names no object; the address is erased without a delete",
			"deployment_id", d.ID(), "address", addr, "error", err)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("delete the failed-log objects of deployment %s: %w", d.ID(), err)
	}
	return true, nil
}

// logFailedLogErasure logs the one line of a failed-log erasure that changed something. A
// failed-log erasure stopped by stoppedBy logs what it erased before it stopped, and
// the error.
func (s *Service) logFailedLogErasure(ctx context.Context, tenant, kind string, named []string, req Request, r Result, stoppedBy error) {
	if req.DryRun || (r.FailedLogCopies == 0 && r.DeploymentsErased == 0 && stoppedBy == nil) {
		return
	}
	if len(named) == 0 {
		named = []string{kind + " " + tenant}
	}
	attrs := []any{"tenant_id", tenant, "named", named, "failed_log_copies", r.FailedLogCopies,
		"failure_messages", r.FailureMessages, "failure_lines", 0, "deployments_erased", r.DeploymentsErased, "reason", req.Reason, "user_id", identity.FromContext(ctx).UserID}
	if stoppedBy != nil {
		attrs = append(attrs, "stopped_by", stoppedBy.Error())
	}
	s.deps.Logger.Info(LogMessage, attrs...)
}

// callerTenant returns the tenant the caller's identity carries, refusing a
// call with no tenant or no reason.
func callerTenant(ctx context.Context, req Request) (string, error) {
	tenant := identity.TenantFromContext(ctx)
	if tenant == "" {
		return "", fmt.Errorf("%w: the call carries no tenant", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.Reason) == "" {
		return "", fmt.Errorf("%w: a reason is required", ErrInvalidRequest)
	}
	return tenant, nil
}

// describe names a deployment that has not ended, and its status.
func describe(d *model.Deployment) string {
	switch {
	case d.Mode() == model.ModeProduction:
		return fmt.Sprintf("attempt %d of task %s is %s", d.Command().Attempt, d.Command().TaskID, d.Status())
	case d.Mode().IsLeg():
		return fmt.Sprintf("%s of node %s of release %s is %s", d.Mode(), d.NodeID(), d.ReleaseID(), d.Status())
	}
	return fmt.Sprintf("%s try %s is %s", d.Mode(), d.ID(), d.Status())
}

func add(a, b Result) Result {
	return Result{FailedLogCopies: a.FailedLogCopies + b.FailedLogCopies, FailureMessages: a.FailureMessages + b.FailureMessages,
		DeploymentsErased: a.DeploymentsErased + b.DeploymentsErased}
}
