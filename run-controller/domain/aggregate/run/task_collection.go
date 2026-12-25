package run

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// TaskCollection is the port the Run aggregate calls to look up or mutate
// child task state without loading the full collection. The adapter that
// satisfies it is bound to the current Unit-of-Work transaction; the
// aggregate is unaware of the transaction.
//
// Read methods return narrow predicates (one row by id, or a boolean).
// Write methods are targeted SQL operations the aggregate orchestrates
// inside its own method bodies.
type TaskCollection interface {
	// LoadAttemptState returns what an attempt report or a lease grant needs
	// of one task: the run that holds it, its status, the attempt it is at,
	// its retry budget, its node key, its identity (job name and node), its
	// first dispatch time, its wait reason and since when it waits, and its
	// dispatch spec, locking the row FOR UPDATE so concurrent writers of the
	// task serialize. The attempt is what the
	// aggregate compares a report's attempt with: a report for the task's
	// current attempt moves the task, one for an older attempt moves only
	// that attempt's row. The second return is false when the row does not
	// exist; err is non-nil only for genuine I/O failures.
	LoadAttemptState(ctx context.Context, taskID uuid.UUID) (state TaskAttemptState, exists bool, err error)

	// LoadAttempt returns attempt number attempt of the task, locking its row
	// FOR UPDATE so concurrent writers of that attempt serialize. The second
	// return is false when the task has no such attempt; err is non-nil only
	// for genuine I/O failures. It leaves the attempt's query list out, which
	// nothing decides from. A caller that also locks the task row
	// (LoadAttemptState) takes that lock first.
	LoadAttempt(ctx context.Context, taskID uuid.UUID, attempt int32) (Attempt, bool, error)

	// SaveAttempt inserts the attempt or replaces the stored one with the same
	// (task, number), saved at savedAt on run-controller's clock. Every save
	// carries the attempt's DispatchedAt, which a new attempt is stored with;
	// a stored dispatch time is never changed. The attempt's last report time
	// is savedAt and never moves backwards. Its next check is NextCheckIn
	// after savedAt when that is set, unchanged when it is not, and cleared
	// once the attempt is final. Of its node telemetry a save replaces what
	// reports told, never when its task was ready; an attempt stored without
	// any stays without, and one saved without any keeps what is stored. The
	// first query list an attempt is saved with is stored beside it at savedAt,
	// and stays as it is.
	SaveAttempt(ctx context.Context, a Attempt, savedAt time.Time) error

	// FailureReasons returns the failure reason of every failed attempt of
	// the task, in attempt order, as the transaction sees them (an attempt
	// SaveAttempt just stored as failed included).
	FailureReasons(ctx context.Context, taskID uuid.UUID) ([]model.FailureReason, error)

	// AddAttempts inserts the attempts run-controller has just dispatched, in one
	// statement: each with its DispatchedAt, run-controller's time of the
	// dispatch, which it must carry, its first check NextCheckIn after its
	// DispatchedAt and, when it keeps node telemetry, when its task was ready.
	// It holds nothing a report tells: none has come yet.
	AddAttempts(ctx context.Context, attempts []Attempt) error

	// HasFailed reports whether any task in the given run ended FAILED or
	// CANCELLED — a terminal unsuccessful task. Pending and running tasks do
	// not match. The run's finalized outcome is failed when it is true.
	HasFailed(ctx context.Context, runID uuid.UUID) (bool, error)

	// HasInFlight reports whether the given run has work in flight: a task of
	// it is dispatched, queued, running or stopping; a pending task of it
	// waits for a node lease whose holder is one of those, so an attempt it
	// waits on is in flight; or a pending task of it waits for a node lease
	// behind an older waiter of a running run (the earlier lease wait, then
	// the lower task id: the order the lease waker grants in), which the
	// node's next grant serves first.
	HasInFlight(ctx context.Context, runID uuid.UUID) (bool, error)

	// HasNonSucceeded reports whether any task in the given run is in a
	// status other than SUCCEEDED. Used by rerun/rebase eligibility checks.
	HasNonSucceeded(ctx context.Context, runID uuid.UUID) (bool, error)

	// GetByNode returns the task at the (project, schema, table) node within
	// the given run. Returns ErrTaskNotFound if no row matches.
	GetByNode(ctx context.Context, runID uuid.UUID, node NodeID) (Task, error)

	// ListRunTasks returns every task of the given run, in node-key order.
	ListRunTasks(ctx context.Context, runID uuid.UUID) ([]Task, error)

	// RunReleasesOf returns, for each task of taskIDs, the release its run
	// is stamped with. A task that does not exist, or whose run names no
	// release, is absent from the map.
	RunReleasesOf(ctx context.Context, taskIDs []uuid.UUID) (map[uuid.UUID]string, error)

	// GetByID returns one task by id. Returns ErrTaskNotFound if no row
	// matches.
	GetByID(ctx context.Context, taskID uuid.UUID) (Task, error)

	// SetStatusAndAttempt writes status and attempt for one task. It does
	// not overwrite a cancelled task. Returns rowsAffected (0 if the task is
	// cancelled or the row is missing). It applies no attempt logic — the Run
	// aggregate decides when a write is warranted; this just persists it.
	SetStatusAndAttempt(ctx context.Context, taskID uuid.UUID, status TaskStatus, attempt int32) (rowsAffected int, err error)

	// BulkCreate inserts every task of a run inside the caller's
	// transaction, so the whole set commits or rolls back together.
	BulkCreate(ctx context.Context, tasks []Task) error

	// MarkDispatched makes each task of taskIDs that is still pending and
	// undispatched dispatched, stamping dispatched_at with at and ending its
	// wait for a lease, and returns the ids it changed.
	MarkDispatched(ctx context.Context, taskIDs []uuid.UUID, at time.Time) ([]uuid.UUID, error)

	// MarkSkipped sets status skipped on each task of taskIDs that is still
	// pending and undispatched, ending its wait for a lease, and returns how
	// many tasks it changed.
	MarkSkipped(ctx context.Context, taskIDs []uuid.UUID) (int, error)

	// SkipPending sets status skipped on every task of the given run that is
	// still pending and undispatched, ending its wait for a lease, and returns
	// how many tasks it changed.
	SkipPending(ctx context.Context, runID uuid.UUID) (int, error)

	// BeginStop stops every task of the given run that has not ended: a
	// dispatched, queued or running task whose current attempt is open
	// (dispatched, queued or running) becomes stopping, and every other one,
	// a pending task or a task with no open current attempt, is cancelled, as
	// no attempt of it can answer a stop; a pending task's wait for a lease
	// ends, and the write lease of each task it cancels is released, since
	// the cancel ends that task (a stopping task keeps its lease). Each one is
	// stamped cancelled_by and cancelled_at with cancelledAt, the instant the
	// Run aggregate cancelled the run at, and stays locked until the
	// transaction ends. A task that succeeded, failed, was skipped or was
	// cancelled is left as it is. It returns how many tasks it cancelled and
	// how many it made stopping.
	BeginStop(ctx context.Context, runID uuid.UUID, cancelledBy string, cancelledAt time.Time) (StopCounts, error)

	// TakeLeases takes the write lease on the node of each claim, in node-key
	// order, and returns the claiming tasks that hold their node's lease when
	// it returns. A node is taken only when no task holds it and no other
	// task waits for it, so a newly ready task never goes ahead of an older
	// waiter; a claiming task that already holds its node's lease keeps it.
	TakeLeases(ctx context.Context, claims []LeaseClaim) (taken []uuid.UUID, err error)

	// WaitForLeases marks each pending task of taskIDs as waiting for its
	// node's write lease since since, the time on run-controller's clock its
	// task was ready: wait_reason node_lease, lease_wait_since since. A task
	// already waiting keeps the time it began to wait, and with it its place
	// among the node's waiters.
	WaitForLeases(ctx context.Context, taskIDs []uuid.UUID, since time.Time) error

	// ReleaseLease deletes the write lease the task holds; a task that holds
	// none is left as it is.
	ReleaseLease(ctx context.Context, taskID uuid.UUID) error

	// TakeLeaseForWaiter takes the write lease on the claim's node for the
	// claiming task, which is the node's waiter being served, when no task
	// holds it; unlike TakeLeases it does not look at the node's other
	// waiters. It reports whether the claiming task holds the lease.
	TakeLeaseForWaiter(ctx context.Context, claim LeaseClaim) (bool, error)

	// GrantableWaits returns the tasks of the given run that wait for their
	// node's write lease and are next in line for it: no task holds the node
	// for the collection's tenant, and the task is the node's oldest waiter
	// (the earliest lease wait, then the lowest task id) among the waiters
	// whose run is running and whose node the tenant holds in their run's
	// release, the waiter the lease waker grants the node to. They come in
	// node-key order, the order every take of leases follows.
	GrantableWaits(ctx context.Context, runID uuid.UUID) ([]LeaseWait, error)

	// RequestStops asks the current attempt of each stopping task of the
	// given run to stop, when that attempt is open (dispatched, queued or
	// running): its stop is requested at cancelledAt, run-controller's time of
	// the cancel, its re-send count restarts at 0 and its next check is
	// NextStopCheckAfter(0) after cancelledAt. It returns those attempts.
	RequestStops(ctx context.Context, runID uuid.UUID, cancelledAt time.Time) ([]StopTarget, error)
}

// TaskAttemptState is one task as an attempt report or a lease grant reads it:
// the run that holds it, its status, the attempt it is at, its retry budget,
// its node in the run's release, its identity (the job name and node it was
// planned with), when it was first dispatched, what it waits for besides its
// upstream tasks and since when, and the spec every dispatch of it carries.
// NodeKey is empty on a task whose run names no release; DispatchedAt is nil on
// a task that was never dispatched; WaitReason is empty and LeaseWaitSince nil
// on a task that waits for nothing else.
type TaskAttemptState struct {
	RunID        uuid.UUID
	Status       TaskStatus
	Attempt      int32
	MaxRetries   int32
	NodeKey      topology.NodeKey
	JobName      string
	ProjectName  string
	SchemaName   string
	TableName    string
	DispatchedAt *time.Time
	WaitReason   WaitReason
	// LeaseWaitSince is when the task began to wait for its node's lease, on
	// run-controller's clock.
	LeaseWaitSince *time.Time
	Spec           DispatchSpec
}

// StopCounts is what BeginStop changed: the pending tasks it cancelled and the
// tasks in flight it made stopping.
type StopCounts struct {
	Cancelled int
	Stopping  int
}

// StopTarget is an attempt run-controller asked to stop: its task, its number, the
// Kubernetes Job that runs it, how often run-controller has re-sent the cancel for
// it, and the timeout it stores (Attempt.Timeout), which LockStops reads so the
// cancel sent again names it (StopQuestion.Cancel); zero when it stores none.
type StopTarget struct {
	TaskID     uuid.UUID
	Attempt    int32
	JobName    string
	ChecksSent int
	Timeout    time.Duration
}
