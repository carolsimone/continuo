// Package repository declares the agent-remediation domain repository ports;
// implementations live in adapters/postgres.
package repository

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
)

// Sentinel errors returned by FixRepository methods.
var (
	// ErrNotFound is returned when a fix row does not exist for the given id.
	ErrNotFound = errors.New("fix not found")
	// ErrPRConflict is returned by BeginPR when the (fix, project) pull
	// request is already claimed for creation (its child pr_state is 'opening'
	// or 'open').
	ErrPRConflict = errors.New("fix PR already claimed")
	// ErrNotSourceResolved is returned by BeginPR when the fix has not
	// completed source resolution (source_resolved=false), so a PR cannot be opened.
	ErrNotSourceResolved = errors.New("fix source not resolved")
	// ErrNotProposed is returned by BeginPR when the try has not reached
	// 'proposed'. A fix still being generated, still being verified by a
	// release check, or already failed by one is not a fix anyone may open
	// a pull request for, and status is the only thing that says so: a python
	// contract fix carries source_resolved=true from the moment it is
	// submitted for its release check, and a failed release check changes nothing
	// but the status.
	ErrNotProposed = errors.New("fix is not in the proposed state")
)

// FixFilter constrains the rows returned by FixRepository.List.
// Zero-value fields are treated as "no filter" for that dimension.
type FixFilter struct {
	Status  string
	PRState string
	// ReleaseID restricts the listing to one release. Source, when set with
	// it, restricts the listing to the tries made for one source of failure
	// in that release.
	ReleaseID string
	Source    string
	// Project, when set, matches fixes whose projects contain it.
	Project string
	Limit   int
}

// FixLister is the repository slice the previous-tries step reads: the
// tries already recorded for a release, which show the model what earlier
// tries changed and why they were rejected. It is a narrower view of the List
// method FixRepository already declares, so a consumer that only needs
// this one slice does not have to depend on the full repository.
type FixLister interface {
	List(ctx context.Context, filter FixFilter) ([]fix.View, error)
}

// OpeningCursor is the keyset position for paginating stuck 'opening' claims
// oldest-first by (created_at, id, project), mirroring release-controller's
// ListCursor. It lets ListStuckOpening resume after the last row a previous
// page returned instead of always re-reading the same oldest prefix: the
// reconciler's opening sweep carries the cursor its previous pass returned
// into the next call, so a persistently unresolvable row (a standing GitHub
// error, for instance) never keeps every row behind it out of every pass.
// Project is part of the key because one fix can now have several
// 'opening' children — one per owning project — that share a (created_at, id);
// without the project tiebreak, resuming after one child would skip past a
// sibling sharing that key and strand it. A nil cursor requests the first page.
type OpeningCursor struct {
	CreatedAt time.Time
	ID        string
	Project   string
}

// OpenPRLister is the repository slice the reconciler's outcome-mirroring
// pass reads: fixes whose PR awaits a terminal outcome, oldest-opened
// first. It is a narrower view of the ListOpenPullRequests method
// FixRepository already declares, so a consumer that only needs this one
// slice does not have to depend on the full repository.
type OpenPRLister interface {
	ListOpenPullRequests(ctx context.Context, limit int) ([]fix.OpenPR, error)
}

// OpeningLister is the repository slice the reconciler's opening sweep reads:
// fixes claimed for PR creation but never recorded, paginated by
// OpeningCursor so a pass resumes where the previous one left off. It is a
// narrower view of the ListStuckOpening method FixRepository already
// declares, so a consumer that only needs this one slice does not have to
// depend on the full repository.
type OpeningLister interface {
	ListStuckOpening(ctx context.Context, limit int, cursor *OpeningCursor) (items []fix.OpeningPR, next *OpeningCursor, err error)
}

// FixRepository persists the fix row of each try and counts the tries of a
// round. The repository is bound to its transaction at construction by the
// UnitOfWork, so methods take only ctx + domain types.
type FixRepository interface {
	// CountTries returns the number of TERMINAL tries recorded for
	// one round of one release, the round's hand-over row left
	// out: the flow's tries are a budget per (release_id, round),
	// counted over the release's whole failing set rather than per node, since
	// one try addresses every node it covers at once, and the next try is
	// numbered after them. The release is part of the key because the flow's
	// tries bound how often one release's failure is retried: a later release is new
	// code, and its tries are its own, never charged to an earlier release's
	// budget. The round is part of the key for the same reason
	// within one release: a human's "try again" on a rejected release starts a
	// fresh round, and its tries are never charged to an earlier round's
	// exhausted budget. In-flight rows — 'generating' (the model call has not
	// resolved), 'awaiting_approval' (a person has not answered the check
	// approval) and 'verifying' (a release check is still validating a
	// proposed fix) — are excluded so a try that has not yet concluded
	// neither spends the flow's tries nor shifts the try number on a
	// redelivery.
	CountTries(ctx context.Context, releaseID string, round int) (int, error)

	// InsertGenerating persists an in-flight 'generating' row for the try just
	// before the model is called. It is idempotent: a redelivery that re-runs the
	// same try collides on (release_id, round, try) and is a no-op, so at most
	// one generating row exists per try.
	InsertGenerating(ctx context.Context, p fix.Fix) error

	// FailGenerating finalizes releaseID's in-flight 'generating' row,
	// transitioning it to 'failed' with reason as its rationale, and returns how
	// many rows it moved. It carries 'failed' into the per-node outcomes too:
	// every node_outcomes entry still marked 'generating' is rewritten to
	// 'failed' with reason, while any already-terminal entry is left as it is.
	// This is load-bearing, not cosmetic — the release page reads a node's own
	// outcome in preference to the row status, so an entry left at 'generating'
	// would keep that node reporting a fix as still being generated even with the
	// row failed.
	//
	// The runner calls it when a remediation ends as a system failure while its
	// fix row is still generating: the row would stay in flight with nothing
	// that will ever finish it, and every reader, the release page included,
	// would keep reporting a fix as still being generated.
	//
	// The match is releaseID alone: one try addresses the release's whole
	// failing set, so at most one row can be generating for a release at a
	// time, and the row it must finalize is unambiguous without a node or
	// error-signature match.
	FailGenerating(ctx context.Context, releaseID, reason string) (int, error)

	// FailLegacyInFlight fails every fix row in flight that belongs to no
	// remediation, and returns how many rows it moved. Such a row is
	// 'generating' or 'verifying' with no remediation: the runner stamps the
	// remediation on every fix row it writes, and a remediation is deleted
	// only once it has finished, when its rows are terminal. So nothing drives
	// a row in flight that has no remediation, and left alone it would stay in
	// flight for good and keep the release page from offering "Try again".
	//
	// Each row moves to 'failed' with reason on it. A row that was generating
	// takes reason as its rationale. A row that was verifying takes it as its
	// verify error and keeps its rationale, edits and release checks. On both,
	// every node_outcomes entry still 'generating' or 'verifying' is rewritten
	// to 'failed' with reason, and any other entry is left as it is, so a
	// reader of a node's own outcome agrees with the row.
	//
	// It is idempotent: a row it moved is no longer in flight, so a second call
	// moves none. A row of a remediation, and a row that is not in flight, are
	// never touched.
	FailLegacyInFlight(ctx context.Context, reason string) (int, error)

	// Upsert records the terminal outcome of a try on the natural key
	// (release_id, round, try): it finalizes the in-flight
	// generating row when one exists (ON CONFLICT … DO UPDATE), or
	// plain-inserts for instant paths that never marked generating (a skipped
	// try, or the round's hand-over row). A fix
	// that carries approvers replaces the row's, and one that carries none
	// keeps the approvers an existing row holds.
	Upsert(ctx context.Context, p fix.Fix) error

	// Get returns the full View for the given fix id.
	// Returns ErrNotFound if no row exists for the id.
	Get(ctx context.Context, id string) (fix.View, error)

	// List returns fixes matching the filter, ordered by created_at DESC.
	// A zero FixFilter returns all rows (up to Limit, if set).
	List(ctx context.Context, filter FixFilter) ([]fix.View, error)

	// BeginPR atomically claims one (fix, project) pull request for
	// creation by transitioning the child fix_pull_request row's pr_state
	// from '' or 'failed' to 'opening', stamping pr_claimed_at with claimedAt.
	// project selects which per-project PR to claim ("" is the legacy sentinel:
	// one PR covering the whole fix); the child row is created on first
	// claim. It returns the data needed to open the PR, narrowed to that
	// project's edits and the nodes it fixed, including the claimed ClaimedAt
	// read back from the row — the caller carries this value forward and hands
	// it to FailStuckOpeningPR if it later needs to release this exact claim.
	// Claiming requires the parent's status='proposed' as well as
	// source_resolved, so a fix still being generated or verified — or one a
	// release check already failed — can never be turned into a pull request.
	// Returns ErrNotSourceResolved if source_resolved=false, ErrNotProposed if
	// the try has not reached 'proposed', ErrPRConflict if that project is
	// already claimed, ErrNotFound if the id is unknown.
	BeginPR(ctx context.Context, id, project, branch string, claimedAt time.Time) (fix.PRClaim, error)

	// RecordPR atomically transitions the (fix, project) child row's
	// pr_state 'opening' -> 'open', writing pr_url, pr_number, pr_opened_by,
	// and pr_opened_at, and clearing pr_claimed_at back to NULL since the claim
	// is resolved. hit reports whether the CAS fired; false means the row was no
	// longer 'opening' — already recorded or failed by another caller since this
	// one's own BeginPR claim — the same compare-and-set contract
	// FailStuckOpeningPR and RecordPROutcome apply to every other write against
	// an in-flight PR claim. Two callers race to record the same claim: the ui
	// PR-creation route, right after the GitHub PR it just created, and the
	// reconciler's opening sweep, after finding that same PR already exists on
	// GitHub for a claim it read as stuck. Whichever reaches the row first wins
	// the CAS; the other's call is a harmless no-op, since both would have
	// written the same pr_url and pr_number for the same branch.
	RecordPR(ctx context.Context, id, project, prURL string, prNumber int, openedBy string, openedAt time.Time) (hit bool, err error)

	// FailStuckOpeningPR resets a stuck 'opening' claim on the (fix,
	// project) child row back to 'failed', clearing pr_claimed_at, but only when
	// the row's current pr_claimed_at still equals observedClaimedAt — the
	// compare-and-set guard that lets a caller release exactly the claim it
	// itself acquired or observed, never a fresher one taken by someone else
	// since. Two callers use it: the ui PR-creation route, with the ClaimedAt
	// its own BeginPR returned, when a downstream S3 or GitHub step fails after
	// the claim; and the reconciler's opening sweep, with the ClaimedAt it read
	// while listing stuck claims. hit reports whether the CAS fired; false
	// covers both "no longer opening" and "re-claimed with a different
	// pr_claimed_at" — neither is an error, and in both cases the call has
	// correctly left the row alone.
	FailStuckOpeningPR(ctx context.Context, id, project string, observedClaimedAt time.Time) (hit bool, err error)

	// ListOpenPullRequests returns one entry per child pull request awaiting a
	// terminal outcome (pr_state='open'), oldest-opened first; a fix split
	// into several per-project PRs yields one entry per open project. Each row
	// carries its Project. limit<=0 means no limit.
	ListOpenPullRequests(ctx context.Context, limit int) ([]fix.OpenPR, error)

	// ListStuckOpening returns up to limit child pull requests claimed for
	// creation but not yet recorded (pr_state='opening'), ordered oldest-created
	// first by (parent fix created_at, parent id, child project), resuming
	// strictly after cursor (nil for the first page). Project is part of the key
	// so a fix's several per-project 'opening' children, which share a
	// (created_at, id), are each visited rather than one skipping the others.
	// Each row carries its Project. next is the
	// cursor of the last row in this page, non-nil only when more rows exist
	// beyond it — nil signals "reached the end of the 'opening' set", which the
	// reconciler's opening sweep uses to wrap back to the first page so a full
	// rotation through every stuck row repeats indefinitely rather than starving
	// rows past the batch limit. limit<=0 defaults to 50. Each row carries its
	// ClaimedAt (pr_claimed_at) — see fix.OpeningPR for why it is
	// essentially always non-nil.
	ListStuckOpening(ctx context.Context, limit int, cursor *OpeningCursor) (items []fix.OpeningPR, next *OpeningCursor, err error)

	// RecordPROutcome atomically transitions the (fix, project) child row's
	// pr_state 'open' -> outcome and sets pr_closed_at. Returns true when the
	// transition fired; false when the row is no longer in 'open' (already
	// terminal or never opened) — an idempotent no-op.
	RecordPROutcome(ctx context.Context, id, project string, outcome fix.PROutcome, closedAt time.Time) (bool, error)

	// MarkFixVerified finalizes a fix the runner verified, every
	// release check having passed, transitioning status 'verifying' ->
	// 'proposed'. It also rewrites every node_outcomes entry still at
	// 'verifying' to 'proposed', so a per-node reader agrees with the row's own
	// status. The fix id and the final summary of each release check come from v, and
	// the summary is written in the same statement. hit reports whether the CAS
	// fired; false means the row was no longer 'verifying', already finalized
	// by a concurrent or repeated pass. It refuses a zero Verified with an
	// error and writes nothing.
	MarkFixVerified(ctx context.Context, v remediation.Verified) (hit bool, err error)

	// MarkVerifyFailed finalizes a fix a release check rejected,
	// transitioning status 'verifying' -> 'failed' and recording verifyErr so
	// the next try can use it as evidence. It also rewrites every
	// node_outcomes entry still at 'verifying' to 'failed'. releaseChecks is
	// the final summary of each release check, written in the same statement. hit reports
	// whether the CAS fired, with the same semantics as MarkFixVerified.
	MarkVerifyFailed(ctx context.Context, id, verifyErr string, releaseChecks []fix.ReleaseCheck) (hit bool, err error)

	// FailAwaitingApproval fails the row id of a try that waits for check
	// approval, as MarkVerifyFailed fails a verifying row: status
	// 'awaiting_approval' -> 'failed', reason recorded as its verify error, and
	// every node_outcomes entry still at 'awaiting_approval' rewritten to
	// 'failed'. The edits, rationale and check approval are kept. hit reports
	// whether the CAS on 'awaiting_approval' fired.
	FailAwaitingApproval(ctx context.Context, id, reason string) (hit bool, err error)

	// AnswerCheckApproval records a person's answer on the row id of a try that
	// waits for check approval: the row must be 'awaiting_approval' and carry no
	// answer yet. hit reports whether that compare-and-set fired; false, with
	// nothing written, means the row no longer waits or was answered already. It
	// returns ErrNotFound when no row has the id. The answer stays on the row
	// whatever the try becomes; no other write changes it.
	AnswerCheckApproval(ctx context.Context, id string, a fix.CheckApproval) (hit bool, err error)

	// ReopenFixRow moves the failed row of one try of the remediation
	// remediationID back in flight, to status, which is generating,
	// awaiting_approval or verifying, with no failure on it. A row reopened generating undoes
	// FailGenerating: it loses its rationale, and each per-node outcome
	// FailGenerating failed (status failed, the row's rationale as reason, no
	// code) is generating again, every other outcome kept as it is; outcomes
	// must be nil. A row reopened awaiting_approval or verifying loses its
	// verify error, keeps its rationale, edits, release checks and check
	// approval, and takes outcomes as its per-node outcomes. It changes only the row of that try whose status is
	// failed, and reports whether it changed one. Any other status, or
	// outcomes given for a row reopened generating, is an error, with nothing
	// written.
	ReopenFixRow(ctx context.Context, remediationID uuid.UUID, try int, status fix.Status, outcomes map[string]fix.NodeOutcome) (reopened bool, err error)

	// RecordApprovers records approvers on the row of one try of a release's
	// round:
	// the row keeps one entry per node, an approver given for a node taking the
	// place of the entry the row holds for it, and its approvers stay sorted by
	// node id. Approvers the row holds for other nodes are kept, so the fixed
	// nodes and the handed-over nodes of one try add up. It returns
	// ErrNotFound, writing nothing, when the release has no row for the try.
	RecordApprovers(ctx context.Context, releaseID string, round, try int, approvers []fix.Approver) error

	// UpdateReleaseCheckPhase records the phase (and, once known, the
	// activation time) of one of the fix's release checks, leaving
	// the others untouched. Called by the gate poller only when the phase it
	// read differs from the stored one.
	UpdateReleaseCheckPhase(ctx context.Context, id, checkID string, phase fix.Phase, activatedAt *time.Time) error
}

// FailureTextFilter selects the fix rows whose failure text FailureTextRepository
// lists: every row, or the rows of one release when ReleaseID is set, with an id
// after After (every row when After is empty), at most Limit of them.
type FailureTextFilter struct {
	ReleaseID string
	After     string
	Limit     int
}

// FailureTextRepository reads and writes the failure text of fix rows, which
// failed-log erasure removes for good. The fix table holds the install's one
// tenant, so it names none. The repository is bound to its transaction at
// construction by the UnitOfWork.
type FailureTextRepository interface {
	// ListFailureText returns the failure text of the fix rows filter selects,
	// ordered by id, and holds their row locks until the unit of work's
	// transaction ends, so no other writer changes them before
	// SaveFailureText writes them back.
	ListFailureText(ctx context.Context, filter FailureTextFilter) ([]fix.FailureText, error)

	// SaveFailureText writes t over the failure text of the fix row t.FixID
	// names, as ListFailureText read it: each node's failure line of the stored
	// heal trigger (matched by position and node id), each node outcome's
	// message, the verify error and each release check's error (matched by
	// position). Every other part of the row, and every other field of its
	// stored trigger, outcomes and release checks, stays as it was. It returns
	// ErrNotFound for an unknown id, and an error when t's trigger lines or
	// check errors do not match the row's.
	SaveFailureText(ctx context.Context, t fix.FailureText) error
}
