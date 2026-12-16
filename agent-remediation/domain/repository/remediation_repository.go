package repository

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
)

// Sentinel errors returned by RemediationRepository methods.
var (
	// ErrLeaseLost is returned by Hold when the caller no longer owns the
	// remediation's lease: another worker claimed it after the lease ended, or
	// the lease ended before the caller extended it.
	ErrLeaseLost = errors.New("remediation lease lost")
	// ErrRemediationNotFound is returned when no remediation row has the given id.
	ErrRemediationNotFound = errors.New("remediation not found")
)

// TryLister is the repository slice the previous_tries step reads: every try
// a tenant's release has had, in every round, with the journal
// rows a later try is shown. RemediationRepository declares it too.
type TryLister interface {
	// ListTriesOfRelease returns one snapshot per try of every remediation of
	// the tenant's release, ordered by round then try. Each
	// snapshot holds its remediation, that try (not necessarily the current
	// one), that try's clusters (ordered by cluster), and of that try's steps
	// only the rows a later try reads back, StepRun.ShownToLaterTries (ordered
	// by id): the done pre-flight rows of its clusters and its done flow-level
	// check rows. Every other row, a prompt or context row with its large
	// output included, is left out. A remediation with no try adds none. It
	// takes no lock and needs no transaction, so a try being written while it
	// reads may be torn.
	ListTriesOfRelease(ctx context.Context, tenantID, releaseID string) ([]remediation.Snapshot, error)
}

// RemediationRepository persists the runner's state: remediations, their tries,
// the clusters of each try and the steps that work on a cluster. A worker owns
// a remediation through a lease, which only the lease methods change.
//
// An implementation bound to a unit of work's transaction is what a step's
// commit uses (Hold, Load and the Save methods, and ListContextOfEarlierTries
// in the commit that ends a remediation), and what resumes a
// remediation a redriven trigger names (LockByRelease, HasLaterRound and the
// Save methods). One bound to the database
// serves the worker, the gate poller, the retention sweeper and the
// previous_tries step, which call ClaimNext, Claim, ReleaseLease, the list
// methods and DeleteFinishedOlderThan outside any transaction, and failed-log
// failed-log erasure, which calls FindRunning, CountFinished and DeleteFinished there.
// Get is a read-only snapshot
// that takes no lock and needs no transaction, so either implementation may
// serve it; the worker calls it inside a read-only unit of work that is rolled
// back. In both places two claimers never get one remediation.
type RemediationRepository interface {
	// Create inserts r. created is false when a remediation already exists for
	// the same (tenant, release, round); that row is left as it was.
	Create(ctx context.Context, r remediation.Remediation) (created bool, err error)

	// FindByRelease returns the remediation of one tenant, release and round.
	FindByRelease(ctx context.Context, tenantID, releaseID string, round int) (remediation.Remediation, bool, error)

	// LockByRelease returns the remediation of one tenant, release and round
	// as Load does, and holds its row lock until the unit of work's
	// transaction ends, so a second transaction's LockByRelease of the same
	// key waits for the first to end and then reads what it committed. found
	// is false when the key has no remediation.
	LockByRelease(ctx context.Context, tenantID, releaseID string, round int) (snap remediation.Snapshot, found bool, err error)

	// HasLaterRound reports whether the tenant's release has a remediation of
	// a round after round, whatever its status.
	HasLaterRound(ctx context.Context, tenantID, releaseID string, round int) (bool, error)

	// Get returns a read-only snapshot of the remediation: the remediation
	// with its current try, and that try's clusters (ordered by cluster) and
	// steps (ordered by id). Try is nil while the remediation has made no try.
	// It returns ErrRemediationNotFound for an unknown id, and an error when
	// the current try has no row. It takes no lock and needs no transaction:
	// its reads are separate, so the snapshot is consistent only while nobody
	// else writes the remediation. The holder of the remediation's lease can
	// rely on it; any other caller may read a torn state, and acts on the
	// remediation only after it claims it and gets it again.
	Get(ctx context.Context, id uuid.UUID) (remediation.Snapshot, error)

	// ListContextOfEarlierTries returns one snapshot per try of the remediation
	// before try before, newest first. Each holds that try, its clusters that
	// have a member among nodes (ordered by cluster) and, of those clusters'
	// steps, only the done context rows (ordered by id); its Remediation is left
	// empty. It reads in the unit of work's transaction. With no node, or no
	// earlier try, it returns none.
	ListContextOfEarlierTries(ctx context.Context, id uuid.UUID, before int, nodes []string) ([]remediation.Snapshot, error)

	// Load returns the remediation as Get does, for a write. It is called in a
	// unit of work after Hold, whose row lock the transaction holds, so the
	// snapshot is the state the transaction's writes change and no other
	// writer changes it before the transaction ends.
	Load(ctx context.Context, id uuid.UUID) (remediation.Snapshot, error)

	// ClaimNext leases the oldest running remediation whose lease is free or
	// ended before now and whose current try is not 'verifying' (the poller owns
	// those) and not 'awaiting_approval' with no answer on its fix row (nothing
	// can be done until a person answers). The lease lasts until now+lease.
	// found is false when none is claimable. Concurrent callers never claim the
	// same row.
	ClaimNext(ctx context.Context, owner string, now time.Time, lease time.Duration) (id uuid.UUID, found bool, err error)

	// Claim leases one remediation, regardless of its try's status, when it is
	// running and its lease is free or ended before now. It reports whether it
	// took the lease.
	Claim(ctx context.Context, id uuid.UUID, owner string, now time.Time, lease time.Duration) (bool, error)

	// Hold extends owner's lease to now+lease. It returns ErrLeaseLost when
	// owner does not hold an unexpired lease on the remediation. Every runner
	// commit calls it first, in the same transaction.
	Hold(ctx context.Context, id uuid.UUID, owner string, now time.Time, lease time.Duration) error

	// ReleaseLease frees the lease when owner holds it, and does nothing
	// otherwise.
	ReleaseLease(ctx context.Context, id uuid.UUID, owner string) error

	// SaveRemediation writes r's status, flow, trigger, current try, failure and
	// UpdatedAt. It never touches the lease, nor the failures and last error,
	// which only CountFailure and ClearFailures change. It returns
	// ErrRemediationNotFound for an unknown id.
	SaveRemediation(ctx context.Context, r remediation.Remediation) error

	// CountFailure raises the remediation's failures by one and records
	// lastError as its last error, leaving the rest of the row as it is. It
	// needs no snapshot, so it records a remediation that cannot be loaded. It
	// returns ErrRemediationNotFound for an unknown id.
	CountFailure(ctx context.Context, id uuid.UUID, lastError string) error

	// ClearFailures sets the remediation's failures to zero and its last error
	// to empty, leaving the rest of the row as it is. It returns
	// ErrRemediationNotFound for an unknown id.
	ClearFailures(ctx context.Context, id uuid.UUID) error

	// SaveTry inserts the try or updates it on (remediation, try).
	SaveTry(ctx context.Context, t remediation.Try) error

	// SaveCluster inserts the cluster or updates it on (remediation, try,
	// cluster).
	SaveCluster(ctx context.Context, c remediation.Cluster) error

	// SaveStep inserts the step run or updates it on (remediation, try,
	// cluster, step, round). The row's id is assigned on insert and kept on
	// update; s.ID is ignored.
	SaveStep(ctx context.Context, s remediation.StepRun) error

	TryLister

	// ListVerifying returns up to limit running remediations whose current try
	// is 'verifying', each as Get returns it, oldest first.
	ListVerifying(ctx context.Context, limit int) ([]remediation.Snapshot, error)

	// ListPastDeadline returns the ids of up to limit running remediations whose
	// current try is still drafting or checking and whose deadline ended before
	// now, oldest deadline first. A verifying try is not listed: the gate's
	// poller owns it, and what ends it is a step that keeps failing.
	ListPastDeadline(ctx context.Context, now time.Time, limit int) ([]uuid.UUID, error)

	// ListFailingSteps returns the ids of up to limit running remediations
	// whose own failures reached minFailures, or whose current try has a step
	// row that has not finished (its status is not done) and whose failures
	// reached minFailures, oldest remediation first. A done row keeps the
	// failures it counted before it succeeded, and does not count.
	ListFailingSteps(ctx context.Context, minFailures, limit int) ([]uuid.UUID, error)

	// DeleteFinishedOlderThan deletes at most limit done and system_failure
	// remediations last updated more than retention ago by the store's own
	// clock, oldest first, with their tries, clusters and steps, and returns how
	// many it deleted. The fixes of a deleted remediation stay, with no
	// remediation. It has the shape of retention.PruneFunc.
	DeleteFinishedOlderThan(ctx context.Context, retention time.Duration, limit int) (int64, error)

	// FindRunning returns the oldest running remediation of the tenant, of its
	// release releaseID when that is not empty. found is false when none runs.
	FindRunning(ctx context.Context, tenantID, releaseID string) (r remediation.Remediation, found bool, err error)

	// CountFinished counts the done and system_failure remediations of the
	// tenant, of its release releaseID when that is not empty.
	CountFinished(ctx context.Context, tenantID, releaseID string) (int64, error)

	// DeleteFinished deletes at most limit done and system_failure remediations
	// of the tenant, of its release releaseID when that is not empty, as
	// DeleteFinishedOlderThan deletes them: with their tries, clusters and
	// steps, leaving their fixes with no remediation. It returns how many it
	// deleted, and never deletes a running remediation.
	DeleteFinished(ctx context.Context, tenantID, releaseID string, limit int) (int64, error)
}
