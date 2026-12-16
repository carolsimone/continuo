// Package repository holds execution-controller's domain repository ports.
// Implementations live in the adapter layer.
package repository

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
)

// DeploymentRepository persists and loads Deployment aggregates from the
// deployments command queue.
type DeploymentRepository interface {
	// Add inserts a new pending Deployment.
	Add(ctx context.Context, d *model.Deployment) error
	// AddAttempt inserts a production Deployment unless its task already has
	// one of the same attempt, and reports whether it did.
	AddAttempt(ctx context.Context, d *model.Deployment) (added bool, err error)
	// LoadByTaskAttempt returns the production deployment of the task's
	// attempt, locked for the rest of the transaction. found is false, with no
	// error, when the task has no production deployment of that attempt.
	LoadByTaskAttempt(ctx context.Context, taskID string, attempt int) (d *model.Deployment, found bool, err error)
	// HasAttemptAfter reports whether the task has a production deployment of
	// a later attempt than attempt.
	HasAttemptAfter(ctx context.Context, taskID string, attempt int) (bool, error)
	// LockEarlierAttempt returns the first started deployment (starting,
	// running or terminating), by id, not named in skip, that no worker holds:
	// an attempt an execution-controller of an earlier version ran itself; it
	// is locked for the rest of the transaction, skipping one another
	// transaction holds. It reports whether there was one.
	LockEarlierAttempt(ctx context.Context, skip []uuid.UUID) (*model.Deployment, bool, error)
	// LockOpenOfRun returns the production deployments of runID that have not
	// ended (pending, reserved, starting, running or terminating), ordered by
	// id, each locked for the rest of the transaction. A row another
	// transaction holds, such as a launch creating its Job, is waited for and
	// returned as that transaction left it, or not at all once it has ended.
	LockOpenOfRun(ctx context.Context, runID string) ([]*model.Deployment, error)
	// LoadForWorker locks and returns the production deployment id names, in
	// whatever status: the attempt a message of the worker names. It returns
	// sql.ErrNoRows when there is none.
	LoadForWorker(ctx context.Context, id uuid.UUID) (*model.Deployment, error)
	// LockAcceptedOnWorker returns the deployments (model.WorkerModes) the worker of
	// tenantID and workerID accepted (it created or adopted their Jobs) that
	// await their result and have no exit record, ordered by id, each locked
	// for the rest of the transaction.
	LockAcceptedOnWorker(ctx context.Context, tenantID, workerID string) ([]*model.Deployment, error)
	// LockStopsOfOfflineWorkers returns the production deployments handed to a
	// worker that were asked to stop (terminating), and the schema Job and
	// dependents drop tries handed to a worker that await their result (starting
	// or running), that have a start-by time in
	// the past and no exit record, and whose worker has no working connection
	// (no instance holds its lease, or its lease ran out), each locked for the
	// rest of the transaction, skipping one another transaction holds, with
	// since when its worker is offline and the deadline its Run intent's
	// recipe gave its Job; and the database's time.
	LockStopsOfOfflineWorkers(ctx context.Context) ([]model.OfflineStop, time.Time, error)
	// LockUnansweredRun returns the first production deployment or schema Job
	// try (model.UnansweredRunModes), by id, not named in skip, handed to a
	// worker whose Run awaits the worker's answer
	// (starting, the Job not accepted, no exit record) and whose start-by time
	// is at least workerprotocol.UnansweredRunMargin past, locked with its Run
	// intent for the rest of the transaction, skipping one another transaction
	// holds, with whether its Run was sent and what the worker's lease row
	// shows of its connection; the database's time; and whether there was one.
	LockUnansweredRun(ctx context.Context, skip []uuid.UUID) (model.UnansweredRun, time.Time, bool, error)
	// Save persists the mutated state of an existing Deployment.
	Save(ctx context.Context, d *model.Deployment) error
	// GetByReleaseNode returns the Deployment of node nodeID in the mode leg
	// of the release check check, or sql.ErrNoRows when none exists. mode
	// scopes the lookup so the validation and seed-build legs of one release
	// (which share release_id) never read each other's rows: outcomes.Recorder
	// passes the terminal Job's mode (ModeValidation, ModeSeedBuild, or
	// ModeCompile).
	GetByReleaseNode(ctx context.Context, check model.ReleaseCheckKey, nodeID string, mode model.Mode) (*model.Deployment, error)
	// PendingValidationCount counts rows of the given mode of the release
	// check check whose
	// outcome is not yet recorded, whatever their status (pending, blocked, in
	// flight or done). 'blocked' rows are waiting for in-set upstreams to
	// complete before they can be dispatched; counting every row without an
	// outcome keeps the aggregate-emit gate from firing before every node has
	// settled.
	// mode scopes the count so a release's validation and seed-build legs are
	// counted independently.
	PendingValidationCount(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) (int, error)
	// ListValidationResults returns all rows of the given mode of the release
	// check check whose outcome is non-NULL. The aggregate gate uses this to build the
	// per-node results array on the per-leg completion emission.
	ListValidationResults(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) ([]*model.Deployment, error)
	// ListValidationByRelease returns every row of the given mode of the
	// release check check as reconstituted aggregates (status, outcome, and UpstreamNodeIDs from
	// job_params). service/validation's propagateGating uses it to compute
	// downstream readiness and to skip transitive downstreams on failure.
	ListValidationByRelease(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) ([]*model.Deployment, error)
	// LockSchemaDrop holds, until the transaction ends, the right to write a
	// drop of tenantID's schema, so two teardowns of one schema are
	// serialised, and reports whether a try of the schema Job that drops it is
	// waiting or in flight, so a teardown asked again writes no second drop
	// beside it. Another tenant's schema of the same name, in its own
	// warehouse, is another schema.
	LockSchemaDrop(ctx context.Context, tenantID, schema string) (bool, error)
	// LockOfflineTry locks the schema Job's or dependents drop's try id while its
	// worker still has no working connection, past its start-by time, with
	// since when it is offline and its Job's deadline; found is false once the
	// worker reconnected or the try no longer awaits its exit record, and
	// while another transaction holds it.
	LockOfflineTry(ctx context.Context, id uuid.UUID) (stop model.OfflineStop, now time.Time, found bool, err error)
	// CandidateSchemaOwner names the releasing project of the release check
	// check, read from its newest row that used a candidate schema (a schema
	// Job's try, or a validation or seed-build row); found is false when it
	// has none. A row that names no releasing project takes the project of the
	// release check's newest compile, the project it released.
	CandidateSchemaOwner(ctx context.Context, check model.ReleaseCheckKey) (project string, found bool, err error)
	// CompiledProject names the project of the newest compile row of the
	// release check check, the project it released; found is false when it
	// has none, as a Python release check has.
	CompiledProject(ctx context.Context, check model.ReleaseCheckKey) (project string, found bool, err error)
	// LockOverdueDrops locks and returns every dependents drop's try that still
	// awaits its answer wait after it was written, skipping rows another
	// transaction holds.
	LockOverdueDrops(ctx context.Context, wait time.Duration) ([]*model.Deployment, error)
}

// ValidationAggregateRepository guards single emission of a release check's
// leg completion event (validation.result:v1 kind=complete /
// seed.build.completed:v1) via the validation_aggregates sentinel table. The
// legs of one release check share its tenant and release but run one after
// another (seed-build BEFORE validation), so the sentinel and the advisory
// lock are keyed on (tenant, release, mode): the seed-build claim must NOT
// block the later validation claim of the same release check, and one
// tenant's claim never blocks another's of the same release id.
type ValidationAggregateRepository interface {
	// LockRelease takes a transaction-scoped advisory lock keyed on
	// (check, mode), serializing one leg's aggregate-emit gate
	// (pending-count -> claim -> emit) across concurrent transactions. It
	// auto-releases at commit/rollback. Without it, two overlapping last-node
	// terminals could each read the other as still pending under READ COMMITTED
	// and both no-op, hanging the leg with no aggregate ever emitted. Keying on
	// mode keeps the validation and seed-build legs of one release from
	// serializing against each other. Must be called inside a transaction,
	// before PendingValidationCount.
	LockRelease(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode) error
	// ClaimEmission inserts a sentinel row for (check, mode). Returns
	// (true, nil) if this caller won the race and should emit the leg's
	// completion event; returns (false, nil) on conflict (another caller already
	// emitted that leg). Keying on mode lets the same release emit both
	// seed.build.completed:v1 and validation.result:v1 (kind=complete).
	ClaimEmission(ctx context.Context, check model.ReleaseCheckKey, mode model.Mode, now time.Time) (bool, error)
}

// CancelledRunsRepository holds the run fence: every run run-controller cancelled,
// in cancelled_runs. No attempt of a fenced run starts, and the worker that
// runs its attempts is asked to stop them.
type CancelledRunsRepository interface {
	// Insert fences runID. Fencing a fenced run again keeps one fence and
	// restarts its age, so a fence outlives the last cancel run-controller sent for
	// the run by DeleteOlderThan's age.
	Insert(ctx context.Context, runID uuid.UUID) error
	// Exists reports whether runID is fenced.
	Exists(ctx context.Context, runID uuid.UUID) (bool, error)
	// HoldRunForDispatch holds runID for a dispatch that may store an
	// attempt of the run, until the current transaction ends. Any number of
	// dispatches hold a run at once. A dispatch waits while a fence of the
	// run is being set, so a fence committed before its hold is granted is
	// one its fence read (Exists) then sees. Call it before that read.
	HoldRunForDispatch(ctx context.Context, runID uuid.UUID) error
	// HoldRunForFence holds runID for the fence about to be set, until the
	// current transaction ends. It waits for every dispatch holding the run,
	// so the fence then sees every attempt those dispatches stored, and every
	// later dispatch waits for the fence. Call it before Insert.
	HoldRunForFence(ctx context.Context, runID uuid.UUID) error
	// DeleteOlderThan removes the fences set more than age ago, by the
	// database clock, and returns how many it removed.
	DeleteOlderThan(ctx context.Context, age time.Duration) (int64, error)
}
