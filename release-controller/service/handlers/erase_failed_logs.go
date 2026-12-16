package handlers

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
)

// ErrInvalidErasure marks a failed-log erasure the caller must correct: no
// reason, a tenant that is not the caller's, a caller with no tenant, or a
// precedent named without its release or its node.
var ErrInvalidErasure = errors.New("invalid failed-log erasure")

// erasurePageSize is how many check ids an erasure of a whole tenant reads at
// a time. Each check is then erased in a transaction of its own, so no
// transaction spans more than one check.
const erasurePageSize = 100

// ErasureCaller is who asks for an erasure: the tenant and the user id the
// call's identity carries.
type ErasureCaller struct {
	TenantID string
	UserID   string
}

// EraseTenantInput asks to erase the failure text of every release check of
// TenantID, which must be the caller's own tenant.
type EraseTenantInput struct {
	Caller   ErasureCaller
	TenantID string
	Reason   string
	DryRun   bool
}

// PrecedentRef names a failure precedent: the rejected release and the node
// that failed in it, as catalog's failure precedent names them.
type PrecedentRef struct {
	ReleaseID string
	NodeID    string
}

// ErasePrecedentsInput asks to erase the failure text of the named failure
// precedents.
type ErasePrecedentsInput struct {
	Caller     ErasureCaller
	Precedents []PrecedentRef
	Reason     string
	DryRun     bool
}

// ErasureResult counts what an erasure removed, or with DryRun would remove:
// the per-node results that held failure text or a log address and the
// failure details that held text. release-controller keeps no failed-log copy
// and no failure line, so it counts none.
type ErasureResult struct {
	FailureMessages int64
}

// EraseTenant blanks, in every release check of the caller's tenant, each
// node's failure text and log addresses in its per-node results and in the
// rejection payload, and the failure detail. Every status, node id, reason,
// timing and count stays. release-controller keeps no tenants: every release
// check is the default tenant's, so a caller of another tenant erases nothing
// here. The checks are read a page of ids at a time and each is erased in a
// transaction of its own.
func EraseTenant(ctx context.Context, d *Deps, in EraseTenantInput) (ErasureResult, error) {
	if err := checkErasureRequest(in.Caller, in.Reason); err != nil {
		return ErasureResult{}, err
	}
	if in.TenantID != in.Caller.TenantID {
		return ErasureResult{}, fmt.Errorf("%w: tenant_id %q is not the caller's tenant %q", ErrInvalidErasure, in.TenantID, in.Caller.TenantID)
	}
	var run erasureRun
	if in.Caller.TenantID == events.DefaultTenantID {
		run = eraseEveryCheck(ctx, d, in.DryRun)
	}
	if !in.DryRun {
		logErasure(ctx, d, in.Caller, "tenant "+in.TenantID, in.Reason, run)
	}
	return run.result(), run.err
}

// ErasePrecedents blanks, for each named precedent, the node's failure text
// and log addresses in the per-node results and the rejection payload of the
// candidate release's own check and of every fix's release check that verifies
// it, and the failure detail of each of those checks that failed on the node,
// since the detail may quote the node's error. A release id that names no
// candidate release still reaches the fixes that verify it; a precedent
// release-controller holds nothing of is skipped.
func ErasePrecedents(ctx context.Context, d *Deps, in ErasePrecedentsInput) (ErasureResult, error) {
	if err := checkErasureRequest(in.Caller, in.Reason); err != nil {
		return ErasureResult{}, err
	}
	if len(in.Precedents) == 0 {
		return ErasureResult{}, fmt.Errorf("%w: name at least one precedent", ErrInvalidErasure)
	}
	for i, p := range in.Precedents {
		if strings.TrimSpace(p.ReleaseID) == "" || strings.TrimSpace(p.NodeID) == "" {
			return ErasureResult{}, fmt.Errorf("%w: precedent %d needs a release id and a node id", ErrInvalidErasure, i+1)
		}
	}
	var run erasureRun
	if in.Caller.TenantID == events.DefaultTenantID {
		run = erasePrecedents(ctx, d, in.Precedents, in.DryRun)
	}
	if !in.DryRun {
		named := make([]string, len(in.Precedents))
		for i, p := range in.Precedents {
			named[i] = p.ReleaseID + "/" + p.NodeID
		}
		logErasure(ctx, d, in.Caller, named, in.Reason, run)
	}
	return run.result(), run.err
}

func checkErasureRequest(caller ErasureCaller, reason string) error {
	if caller.TenantID == "" {
		return fmt.Errorf("%w: the call carries no tenant", ErrInvalidErasure)
	}
	if strings.TrimSpace(reason) == "" {
		return fmt.Errorf("%w: a reason is required", ErrInvalidErasure)
	}
	return nil
}

// erasureRun is what an erasure did before it ended: the failure messages it
// removed (or would remove), the checks it changed, and the error that
// stopped it.
type erasureRun struct {
	messages int64
	checks   int
	err      error
}

func (r erasureRun) result() ErasureResult { return ErasureResult{FailureMessages: r.messages} }

// logErasure writes one line for an erasure that changed something, even one
// an error stopped part way, so every change is on record.
func logErasure(ctx context.Context, d *Deps, caller ErasureCaller, named any, reason string, run erasureRun) {
	if run.checks == 0 {
		return
	}
	attrs := []any{
		"tenant_id", caller.TenantID, "named", named, "failure_messages", run.messages,
		"release_checks", run.checks, "reason", reason, "user_id", caller.UserID,
	}
	if run.err != nil {
		attrs = append(attrs, "stopped_by", run.err.Error())
	}
	d.Logger.InfoContext(ctx, "failed-log erasure", attrs...)
}

func eraseEveryCheck(ctx context.Context, d *Deps, dryRun bool) erasureRun {
	var run erasureRun
	after := ""
	for {
		ids, err := d.NewUoW().ReleaseCheckRepo().CheckIDsAfter(ctx, after, erasurePageSize)
		if err != nil {
			run.err = fmt.Errorf("list release checks: %w", err)
			return run
		}
		if len(ids) == 0 {
			return run
		}
		if run.eraseChecks(ctx, d, ids, releasecheck.AllNodes(), dryRun); run.err != nil {
			return run
		}
		after = ids[len(ids)-1]
	}
}

func erasePrecedents(ctx context.Context, d *Deps, refs []PrecedentRef, dryRun bool) erasureRun {
	var run erasureRun
	var releases []string
	nodes := map[string][]string{}
	for _, p := range refs {
		if _, seen := nodes[p.ReleaseID]; !seen {
			releases = append(releases, p.ReleaseID)
		}
		nodes[p.ReleaseID] = append(nodes[p.ReleaseID], p.NodeID)
	}
	for _, releaseID := range releases {
		repo := d.NewUoW().ReleaseCheckRepo()
		var ids []string
		c, err := repo.Get(ctx, releaseID)
		if err != nil {
			run.err = fmt.Errorf("get release %s: %w", releaseID, err)
			return run
		}
		if c != nil && c.Kind() == releasecheck.KindCandidate {
			ids = append(ids, releaseID)
		}
		fixes, err := repo.FixIDsVerifying(ctx, releaseID)
		if err != nil {
			run.err = fmt.Errorf("list the fixes of release %s: %w", releaseID, err)
			return run
		}
		ids = append(ids, fixes...)
		if run.eraseChecks(ctx, d, ids, releasecheck.Nodes(nodes[releaseID]...), dryRun); run.err != nil {
			return run
		}
	}
	return run
}

// eraseChecks erases the scope's failure text from each check of ids, or with
// dryRun counts it, and adds what it did to the run.
func (r *erasureRun) eraseChecks(ctx context.Context, d *Deps, ids []string, scope releasecheck.ErasureScope, dryRun bool) {
	for _, id := range ids {
		if dryRun {
			c, err := d.NewUoW().ReleaseCheckRepo().Get(ctx, id)
			if err != nil {
				r.err = fmt.Errorf("get release check %s: %w", id, err)
				return
			}
			if c != nil {
				r.messages += int64(c.FailureTextIn(scope).Messages())
			}
			continue
		}
		erased, changed, err := eraseCheck(ctx, d, id, scope)
		if err != nil {
			r.err = err
			return
		}
		r.messages += int64(erased.Messages())
		if changed {
			r.checks++
		}
	}
}

// eraseCheck erases the scope's failure text from one check in a transaction
// of its own, under the check's row lock, and writes only the erased fields.
// changed reports whether it wrote anything: a check already erased is left
// alone.
func eraseCheck(ctx context.Context, d *Deps, id string, scope releasecheck.ErasureScope) (releasecheck.Erasure, bool, error) {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return releasecheck.Erasure{}, false, fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck
	c, err := u.ReleaseCheckRepo().Load(ctx, id)
	if err != nil {
		return releasecheck.Erasure{}, false, fmt.Errorf("load release check %s: %w", id, err)
	}
	if c == nil {
		return releasecheck.Erasure{}, false, nil
	}
	erased := c.EraseFailureText(scope)
	changed := !erased.IsZero()
	if p := c.RejectionPayload(); len(p) > 0 {
		out, payloadChanged, err := d.RejectionPayloads.EraseFailureText(p, scope, scope.CoversFailDetail(c.FailingNodes()))
		if err != nil {
			return releasecheck.Erasure{}, false, fmt.Errorf("erase the rejection payload of %s: %w", id, err)
		}
		if payloadChanged {
			c.SetRejectionPayload(out)
			changed = true
		}
	}
	if !changed {
		return erased, false, nil
	}
	if err := u.ReleaseCheckRepo().SaveErasedFailureText(ctx, c); err != nil {
		return releasecheck.Erasure{}, false, fmt.Errorf("save erased release check %s: %w", id, err)
	}
	if err := u.Commit(); err != nil {
		return releasecheck.Erasure{}, false, fmt.Errorf("commit erased release check %s: %w", id, err)
	}
	return erased, true, nil
}
