package run

import (
	"context"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/carolsimone/continuo/pkg/domain"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/num"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// Run is the aggregate root. State is unexported and mutated only through
// methods on this type. The repository adapter uses the package-internal
// HydrateRun constructor to rebuild a Run from persisted rows; application
// code never calls Hydrate.
type Run struct {
	// tenantID is the tenant the run belongs to; never empty.
	tenantID     string
	runID        uuid.UUID
	scheduleName string

	// runs columns
	status      RunStatus
	kind        Kind
	sourceRunID *uuid.UUID
	// release is the release this run runs on; the zero stamp when the run
	// names none.
	release ReleaseStamp
	// initiatedBy records the user who started this run, or the "system"
	// sentinel for cron / platform-initiated runs. Stamped at creation and
	// immutable thereafter.
	initiatedBy string
	// operation is the dbt verb this run applies to its nodes (run/test/build/full_refresh).
	// Stamped at construction; stays with the run so its child tasks can be
	// stamped identically at dispatch.
	operation          model.Operation
	createdAt          time.Time
	startedAt          *time.Time
	completedAt        *time.Time
	lastProgressAt     *time.Time
	cancelledAt        *time.Time
	cancelledBy        *string
	cancellationReason *string
	// plannedAt is when Start chose and stored the run's tasks; nil on a run
	// whose tasks run-controller did not choose.
	plannedAt *time.Time
	// failureReason says why the run failed when no task of it failed; nil
	// otherwise.
	failureReason *RunFailureReason
	// scheduledFor is the slot of its schedule a cron run was fired for; nil
	// on every other run.
	scheduledFor *time.Time

	// totalTaskCount is nil until the run's child set is known (it is stamped by
	// Start). nil mirrors a NULL total_task_count column.
	totalTaskCount    *int32
	terminalTaskCount int32

	changes changeSet
}

// changeSet records which runs columns were mutated since the
// aggregate was loaded. The repository adapter consults it on SaveRun to
// dispatch to the correct tuned SQL method.
type changeSet struct {
	created                bool
	statusDirty            bool
	totalTaskCountDirty    bool
	terminalTaskCountDirty bool
	cancelDirty            bool
	startedDirty           bool
	completedDirty         bool
	heartbeatDirty         bool
	plannedDirty           bool
}

// HydrateRun rebuilds a Run from persisted runs columns. Used by
// the postgres adapter inside LoadRunForUpdate / GetRun. Application code MUST
// NOT call this — use one of the New* constructors instead.
func HydrateRun(
	tenantID string,
	runID uuid.UUID,
	scheduleName string,
	status RunStatus,
	kind Kind,
	sourceRunID *uuid.UUID,
	initiatedBy string,
	operation model.Operation,
	createdAt time.Time,
	startedAt, completedAt, lastProgressAt, cancelledAt *time.Time,
	cancelledBy, cancellationReason *string,
	total *int32,
	terminal int32,
) *Run {
	return &Run{
		tenantID:           tenantID,
		runID:              runID,
		scheduleName:       scheduleName,
		status:             status,
		kind:               kind,
		sourceRunID:        sourceRunID,
		initiatedBy:        initiatedBy,
		operation:          operation,
		createdAt:          createdAt,
		startedAt:          startedAt,
		completedAt:        completedAt,
		lastProgressAt:     lastProgressAt,
		cancelledAt:        cancelledAt,
		cancelledBy:        cancelledBy,
		cancellationReason: cancellationReason,
		totalTaskCount:     total,
		terminalTaskCount:  terminal,
	}
}

// HydrateRelease restores the release stamp read from runs.
// Adapter-only: domain code receives the stamp through a constructor.
func (r *Run) HydrateRelease(s ReleaseStamp) { r.release = s }

// HydratePlannedAt restores planned_at read from runs.
// Adapter-only: domain code plans a run through Start.
func (r *Run) HydratePlannedAt(at *time.Time) { r.plannedAt = at }

// HydrateFailureReason restores failure_reason read from runs.
// Adapter-only: domain code sets it when the run fails without a failed task.
func (r *Run) HydrateFailureReason(reason *RunFailureReason) { r.failureReason = reason }

// HydrateScheduledFor restores scheduled_for read from runs.
// Adapter-only: domain code stamps it through SetScheduledFor.
func (r *Run) HydrateScheduledFor(slot *time.Time) { r.scheduledFor = slot }

// SetScheduledFor stamps a cron run, before it is first saved, with the slot of
// its schedule it is fired for: the instant the schedule's cron named, which
// the run is stored with. A run of any other kind is ErrNotACronRun and keeps
// no slot.
func (r *Run) SetScheduledFor(slot time.Time) error {
	if r.kind != KindCron {
		return fmt.Errorf("%w: run %s is of kind %s", ErrNotACronRun, r.runID, r.kind)
	}
	s := slot
	r.scheduledFor = &s
	return nil
}

// MaxScheduleNameChars is the longest schedule name, counted in characters, a
// run carries; every run constructor refuses a longer one. Every schedule name
// is held to it: a schedule with a longer name could never record a run.
const MaxScheduleNameChars = 50

// ValidateScheduleName returns ErrScheduleNameRequired for an empty schedule
// name and ErrScheduleNameTooLong for one of more than MaxScheduleNameChars
// characters, counted as characters rather than bytes. It is the check every
// run constructor makes of its schedule name, so a caller can refuse a name
// before it reads or writes anything.
func ValidateScheduleName(name string) error {
	if name == "" {
		return ErrScheduleNameRequired
	}
	if n := utf8.RuneCountInString(name); n > MaxScheduleNameChars {
		return scheduleNameTooLongError{chars: n}
	}
	return nil
}

// scheduleNameTooLongError is ErrScheduleNameTooLong for a name of chars
// characters; its message names the limit and the name's length.
type scheduleNameTooLongError struct{ chars int }

func (e scheduleNameTooLongError) Error() string {
	return fmt.Sprintf("schedule_name must be at most %d characters long, not %d", MaxScheduleNameChars, e.chars)
}

func (e scheduleNameTooLongError) Is(target error) bool { return target == ErrScheduleNameTooLong }

// NewPendingRun creates the PENDING Run id of a schedule, fired by cron or
// started by hand. The caller chooses id, so a command can record the run it
// creates before the run exists; a nil id is ErrRunIDRequired, and a schedule
// name ValidateScheduleName refuses is its error. A manual run's caller flow:
// ValidateScheduleName → SchedulePolicy.EnsureScheduleKnown →
// SchedulePolicy.EnsureNoActiveRun → NewPendingRun → SaveRun → Start →
// SaveRun. A cron fire calls neither ValidateScheduleName nor
// EnsureScheduleKnown, since its schedule's row authorises the name, so
// NewPendingRun is what refuses a row whose name is too long; a fire stamps
// the run with its slot (SetScheduledFor) before the first SaveRun.
//
// operation is the dbt verb (run/test/build) the run applies to every node it
// executes. Callers other than a manual StartRun (cron, etc.) pass
// model.OperationRun.
//
// stamp is the release the run runs on: the live release when the run is created.
func NewPendingRun(
	tenantID string,
	id uuid.UUID,
	scheduleName string,
	kind Kind,
	sourceRunID *uuid.UUID,
	initiatedBy string,
	operation model.Operation,
	stamp ReleaseStamp,
	now time.Time,
) (*Run, error) {
	if tenantID == "" {
		return nil, ErrNoTenant
	}
	if err := ValidateScheduleName(scheduleName); err != nil {
		return nil, err
	}
	if id == uuid.Nil {
		return nil, ErrRunIDRequired
	}
	if !kind.IsValid() {
		return nil, ErrInvalidKind
	}
	r := &Run{
		tenantID:     tenantID,
		runID:        id,
		scheduleName: scheduleName,
		status:       RunStatusPending,
		kind:         kind,
		sourceRunID:  sourceRunID,
		initiatedBy:  initiatedBy,
		operation:    operation,
		release:      stamp,
		createdAt:    now,
	}
	r.changes.created = true
	return r, nil
}

// NewDerivedRun creates the PENDING Run id for rerun/rebase; a nil id is
// ErrRunIDRequired. The derived run inherits the source run's operation:
// rerun/rebase re-issue the source run's dbt verb (run/build) against the
// derived task set; the planner refuses a test source. Stamps last_progress_at
// so dashboards show the new run immediately.
//
// stamp is the release the run runs on: the source run's for a rerun, the
// live release for a rebase.
func NewDerivedRun(
	tenantID string,
	id uuid.UUID,
	scheduleName string,
	kind Kind,
	sourceRunID uuid.UUID,
	stamp ReleaseStamp,
	initiatedBy string,
	operation model.Operation,
	now time.Time,
) (*Run, error) {
	if tenantID == "" {
		return nil, ErrNoTenant
	}
	if err := ValidateScheduleName(scheduleName); err != nil {
		return nil, err
	}
	if id == uuid.Nil {
		return nil, ErrRunIDRequired
	}
	if kind != KindRerun && kind != KindRebase {
		return nil, ErrInvalidKind
	}
	r := &Run{
		tenantID:       tenantID,
		runID:          id,
		scheduleName:   scheduleName,
		status:         RunStatusPending,
		kind:           kind,
		sourceRunID:    &sourceRunID,
		initiatedBy:    initiatedBy,
		operation:      operation,
		release:        stamp,
		createdAt:      now,
		lastProgressAt: &now,
	}
	r.changes.created = true
	return r, nil
}

// NewSingleNodeRun creates the RUNNING single-task Run id; a nil id is
// ErrRunIDRequired. operation is the dbt verb (run/test/build/full_refresh)
// the run applies to its node.
//
// stamp is the release the run runs on; the zero stamp names none.
func NewSingleNodeRun(
	tenantID string,
	id uuid.UUID,
	scheduleName string,
	operation model.Operation,
	sourceRunID *uuid.UUID,
	initiatedBy string,
	stamp ReleaseStamp,
	now time.Time,
) (*Run, error) {
	if tenantID == "" {
		return nil, ErrNoTenant
	}
	if err := ValidateScheduleName(scheduleName); err != nil {
		return nil, err
	}
	if id == uuid.Nil {
		return nil, ErrRunIDRequired
	}
	r := &Run{
		tenantID:       tenantID,
		runID:          id,
		scheduleName:   scheduleName,
		status:         RunStatusRunning,
		kind:           KindSingleNodeRun,
		sourceRunID:    sourceRunID,
		initiatedBy:    initiatedBy,
		operation:      operation,
		release:        stamp,
		createdAt:      now,
		lastProgressAt: &now,
	}
	r.changes.created = true
	return r, nil
}

// NewPromotedSeedsRun creates a RUNNING Run that loads seeds of a release into
// the production schema, one task per seed.
//
// The caller derives the run id deterministically from the release, so
// planning the same release again resolves to a run that already exists
// instead of minting a second one that would load the same seeds.
//
// The run records stamp, the live release whose seeds it loads.
//
// The run carries no operation: a seed is materialised by its own dbt verb,
// chosen downstream from the node type, not by a verb selected here.
func NewPromotedSeedsRun(
	tenantID string,
	id uuid.UUID,
	scheduleName string,
	stamp ReleaseStamp,
	now time.Time,
) (*Run, error) {
	if tenantID == "" {
		return nil, ErrNoTenant
	}
	if err := ValidateScheduleName(scheduleName); err != nil {
		return nil, err
	}
	if id == uuid.Nil {
		return nil, ErrRunIDRequired
	}
	if stamp.ReleaseID == "" {
		return nil, ErrReleaseIDRequired
	}
	r := &Run{
		tenantID:       tenantID,
		runID:          id,
		scheduleName:   scheduleName,
		status:         RunStatusRunning,
		kind:           KindPromoteSeed,
		release:        stamp,
		initiatedBy:    "system",
		createdAt:      now,
		lastProgressAt: &now,
	}
	r.changes.created = true
	return r, nil
}

// ============================================================================
// Getters (read-only — adapters and gRPC mappers use these)
// ============================================================================

func (r *Run) TenantID() string                 { return r.tenantID }
func (r *Run) RunID() uuid.UUID                 { return r.runID }
func (r *Run) ScheduleName() string             { return r.scheduleName }
func (r *Run) Status() RunStatus                { return r.status }
func (r *Run) Kind() Kind                       { return r.kind }
func (r *Run) SourceRunID() *uuid.UUID          { return r.sourceRunID }
func (r *Run) Release() ReleaseStamp            { return r.release }
func (r *Run) ReleaseID() string                { return r.release.ReleaseID }
func (r *Run) InitiatedBy() string              { return r.initiatedBy }
func (r *Run) Operation() model.Operation       { return r.operation }
func (r *Run) CreatedAt() time.Time             { return r.createdAt }
func (r *Run) StartedAt() *time.Time            { return r.startedAt }
func (r *Run) CompletedAt() *time.Time          { return r.completedAt }
func (r *Run) LastProgressAt() *time.Time       { return r.lastProgressAt }
func (r *Run) CancelledAt() *time.Time          { return r.cancelledAt }
func (r *Run) CancelledBy() *string             { return r.cancelledBy }
func (r *Run) CancellationReason() *string      { return r.cancellationReason }
func (r *Run) PlannedAt() *time.Time            { return r.plannedAt }
func (r *Run) FailureReason() *RunFailureReason { return r.failureReason }
func (r *Run) ScheduledFor() *time.Time         { return r.scheduledFor }
func (r *Run) TotalTaskCount() *int32           { return r.totalTaskCount }
func (r *Run) TerminalTaskCount() int32         { return r.terminalTaskCount }

func (r *Run) IsTerminal() bool { return r.status.IsTerminal() }
func (r *Run) IsActive() bool   { return r.status.IsActive() }

// ============================================================================
// Change tracking exposed to the repository adapter
// ============================================================================

// Changes returns the changeSet for the repository adapter. The Save method
// reads it to choose tuned SQL. After SaveRun completes, the adapter resets
// the changeSet via ResetChanges.
func (r *Run) Changes() changeSet { return r.changes }
func (r *Run) ResetChanges()      { r.changes = changeSet{} }

// changeSet accessors — exposed so the postgres adapter can read which fields
// were mutated without coupling to the unexported struct fields.
func (c changeSet) IsCreated() bool                { return c.created }
func (c changeSet) IsStatusDirty() bool            { return c.statusDirty }
func (c changeSet) IsTotalTaskCountDirty() bool    { return c.totalTaskCountDirty }
func (c changeSet) IsTerminalTaskCountDirty() bool { return c.terminalTaskCountDirty }
func (c changeSet) IsCancelDirty() bool            { return c.cancelDirty }
func (c changeSet) IsStartedDirty() bool           { return c.startedDirty }
func (c changeSet) IsCompletedDirty() bool         { return c.completedDirty }
func (c changeSet) IsHeartbeatDirty() bool         { return c.heartbeatDirty }
func (c changeSet) IsPlannedDirty() bool           { return c.plannedDirty }

// Start stores the tasks plan chose for r and dispatches the plan's ready
// tasks. g is the slice of r's release the plan was chosen from; every task
// reads its node there.
//
// Each planned task gets the id TaskIDFor derives for r's tenant, r and its node,
// its node's Job name, the node's image and the planned task's operation (r's
// when it names none), plan reason, dependents check and the seed it rebuilds
// after. A pending task gets status pending and the retry budget of d; an
// inherited task gets status succeeded, no retry budget and the task it
// inherits from, and is never dispatched.
//
// A task the plan refused (Refusal) never starts a container: it is stored
// failed, with an attempt 0 stored failed in the class of its refusal, naming
// the refusal as its reason and the planned task's reason as its error
// message, never dispatched and finished at now, and a TaskRefused records it.
// Every pending task reached from it over g's edges, passing only through such
// tasks, is stored skipped, as the failure of a task skips what it blocks.
//
// Every task is stored first; then, on a run that writes its nodes (every
// operation but test), each ready task claims its node's write lease, and a
// ready task whose node another task holds or waits for stays pending, waiting
// for the lease, undispatched. Each other ready task is made dispatched at
// now, with its attempt 0 stored dispatched and due for its first check
// (NextCheckAfter), and recorded as a TaskDispatched of attempt 0, in key
// order, with its spec and its node's timeout (TaskTimeout). The run records
// the plan: planned_at, the total task count, the inherited, refused and
// skipped tasks as terminal, init status completed, status running,
// started_at and its progress clock. It starts, and is planned, at now, or at
// its creation when now is before it (startTime). A plan without a pending task leaves
// nothing to run, so the run finalizes succeeded at once; a plan whose every
// task it would run was refused or skipped finalizes failed at once.
//
// Start refuses, before it stores anything: a terminal run (ErrAlreadyTerminal),
// a run whose tasks are already stored (ErrAlreadyPlanned), a plan without
// tasks (ErrNoNodes), a plan naming a node g does not hold
// (ErrPlanNodeNotInGraph), and a plan whose ready list names a task that is
// not one of its pending tasks, a refused or skipped one included
// (ErrPlanReadyNotPending).
func (r *Run) Start(
	ctx context.Context,
	tasks TaskCollection,
	plan runplan.Plan,
	g topology.Graph,
	d TaskDefaults,
	now time.Time,
) ([]DomainEvent, error) {
	if r.IsTerminal() {
		return nil, ErrAlreadyTerminal
	}
	if r.plannedAt != nil {
		return nil, ErrAlreadyPlanned
	}
	if len(plan.Tasks) == 0 {
		return nil, ErrNoNodes
	}
	refused := make(map[topology.NodeKey]bool)
	runnable := make(map[topology.NodeKey]bool, len(plan.Tasks))
	for _, p := range plan.Tasks {
		switch {
		case p.Inherited:
		case p.Refusal != "":
			refused[p.Key] = true
		default:
			runnable[p.Key] = true
		}
	}
	blocked := blockedBy(g, refused, runnable)
	pending := make(map[topology.NodeKey]bool, len(runnable))
	for k := range runnable {
		if !blocked[k] {
			pending[k] = true
		}
	}
	ready := make(map[topology.NodeKey]bool, len(plan.Ready))
	for _, k := range plan.Ready {
		if !pending[k] {
			return nil, fmt.Errorf("%w: %s", ErrPlanReadyNotPending, k)
		}
		ready[k] = true
	}

	built := make([]Task, 0, len(plan.Tasks))
	var toDispatch []readyTask
	var refusals []refusedTask
	terminal := int32(0)
	for _, p := range plan.Tasks {
		n, ok := g.Node(p.Key)
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrPlanNodeNotInGraph, p.Key)
		}
		jobName, err := domain.ComputeJobName(n.ProjectName, n.SchemaName, n.TableName, r.runID.String(), 0)
		if err != nil {
			return nil, fmt.Errorf("name the job of %s: %w", p.Key, err)
		}
		t := Task{
			TaskID:          TaskIDFor(r.tenantID, r.runID, p.Key),
			ScheduleID:      r.runID,
			CreatedAt:       now,
			ProjectName:     n.ProjectName,
			SchemaName:      n.SchemaName,
			TableName:       n.TableName,
			NodeKey:         p.Key,
			JobName:         jobName,
			Status:          TaskStatusPending,
			MaxRetries:      int(d.MaxRetries),
			ImageTag:        n.ImageTag,
			Operation:       r.operation,
			PlanReason:      p.Reason,
			DependentsCheck: p.DependentsCheck,
			RebuildOf:       p.RebuildOf,

			OverridesFullRefreshSetting: p.OverridesFullRefreshSetting,
		}
		if p.Operation != nil {
			t.Operation = *p.Operation
		}
		switch {
		case p.Inherited:
			root := p.InheritedFrom
			t.Status = TaskStatusSucceeded
			t.MaxRetries = 0
			t.InheritedFromTaskID = &root
			terminal++
		case refused[p.Key]:
			t.Status = TaskStatusFailed
			refusals = append(refusals, refusedTask{task: t, reason: p.Refusal})
			terminal++
		case blocked[p.Key]:
			t.Status = TaskStatusSkipped
			terminal++
		case ready[p.Key]:
			toDispatch = append(toDispatch, readyTask{taskID: t.TaskID, node: n, jobName: jobName, spec: t.Spec()})
		}
		built = append(built, t)
	}

	if err := tasks.BulkCreate(ctx, built); err != nil {
		return nil, fmt.Errorf("bulk create tasks: %w", err)
	}
	refusedEvents, err := r.refuse(ctx, tasks, refusals, now)
	if err != nil {
		return nil, err
	}
	events, err := r.dispatch(ctx, tasks, toDispatch, d, now)
	if err != nil {
		return nil, fmt.Errorf("dispatch the ready tasks: %w", err)
	}
	events = append(events, refusedEvents...)

	total := num.ClampInt32(len(built))
	r.totalTaskCount = &total
	r.terminalTaskCount = terminal
	started := r.startTime(now)
	planned := started
	r.plannedAt = &planned
	r.status = RunStatusRunning
	r.startedAt = &started
	r.changes.totalTaskCountDirty = true
	r.changes.terminalTaskCountDirty = true
	r.changes.plannedDirty = true
	r.changes.statusDirty = true
	r.changes.startedDirty = true
	r.recordProgress(now)

	if !plan.HasPending() {
		return append(events, r.finalize(RunStatusSucceeded, now)...), nil
	}
	if terminal == total {
		return append(events, r.finalize(RunStatusFailed, now)...), nil
	}
	return events, nil
}

// blockedBy returns the runnable tasks reached from a refused task over g's
// edges, passing only through runnable tasks: none of them can run once the
// task above it never will.
func blockedBy(g topology.Graph, refused, runnable map[topology.NodeKey]bool) map[topology.NodeKey]bool {
	blocked := make(map[topology.NodeKey]bool)
	stack := make([]topology.NodeKey, 0, len(refused))
	for k := range refused {
		stack = append(stack, k)
	}
	for len(stack) > 0 {
		k := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		for _, down := range g.Downstreams(k) {
			if runnable[down] && !blocked[down] {
				blocked[down] = true
				stack = append(stack, down)
			}
		}
	}
	return blocked
}

// refusedTask is a task of a run its plan refused, as Start stores it, and why
// it was refused.
type refusedTask struct {
	task   Task
	reason model.FailureReason
}

// refuse stores attempt 0 of each refused task, in the order given: failed in
// the class of its refusal, naming the refusal as its reason and the task's
// plan reason as its error message, never dispatched, stored and finished at
// now. It records a TaskRefused for each.
func (r *Run) refuse(ctx context.Context, tasks TaskCollection, refusals []refusedTask, now time.Time) ([]DomainEvent, error) {
	events := make([]DomainEvent, 0, len(refusals))
	for _, rt := range refusals {
		reason, class := string(rt.reason), string(rt.reason.Class())
		stored, finished := now, now
		a := Attempt{TaskID: rt.task.TaskID, Number: 0, JobName: rt.task.JobName, Status: AttemptFailed,
			FailureClass: &class, FailureReason: &reason, DispatchedAt: &stored, FinishedAt: &finished}
		if rt.task.PlanReason != "" {
			detail := rt.task.PlanReason
			a.ErrorMessage = &detail
		}
		if err := tasks.SaveAttempt(ctx, a, now); err != nil {
			return nil, fmt.Errorf("store the refused attempt of %s: %w", rt.task.NodeKey, err)
		}
		events = append(events, TaskRefused{ID: r.runID, TenantID: r.tenantID, TaskID: rt.task.TaskID,
			Key: rt.task.NodeKey, Operation: rt.task.Operation, Reason: rt.reason, Detail: rt.task.PlanReason})
	}
	return events, nil
}

// Cancel cancels r at now, by by for reason, and stops its work. Its tasks in
// flight (dispatched, queued or running) whose current attempt is open become
// stopping, and that attempt of each is asked to stop, each keeping its node's
// write lease until the report that ends it; its other unended tasks, the
// pending ones and those with no open attempt, are cancelled, release their
// leases (BeginStop) and count terminal. r records cancelled_at, cancelled_by
// and cancellation_reason, and RunCancelled, naming no attempt, is recorded.
//
// With a task stopping, r becomes cancelling: it stays active, starts nothing
// more, and ends cancelled on the report that ends its last task
// (RecordAttemptReport). With nothing in flight, r ends cancelled at once,
// completed at now or, when now is before r's start, at its start (endTime),
// and RunFinalized is recorded with it.
//
// Cancel refuses a run that has ended (ErrAlreadyTerminal) and a run that is
// already cancelling (ErrAlreadyCancelling), before it touches a task. It
// fails with ErrStopUnanswerable when a task it made stopping has no attempt
// it could ask to stop, so the caller rolls the cancel back rather than leave
// a run that no report would ever end.
func (r *Run) Cancel(
	ctx context.Context,
	tasks TaskCollection,
	by, reason string,
	now time.Time,
) ([]DomainEvent, error) {
	if r.IsTerminal() {
		return nil, ErrAlreadyTerminal
	}
	if r.status == RunStatusCancelling {
		return nil, ErrAlreadyCancelling
	}
	counts, err := tasks.BeginStop(ctx, r.runID, by, now)
	if err != nil {
		return nil, fmt.Errorf("stop the tasks of run %s: %w", r.runID, err)
	}
	if counts.Stopping > 0 {
		targets, err := tasks.RequestStops(ctx, r.runID, now)
		if err != nil {
			return nil, fmt.Errorf("ask the attempts of run %s to stop: %w", r.runID, err)
		}
		if len(targets) != counts.Stopping {
			return nil, fmt.Errorf("run %s: %d tasks stopping, %d attempts asked to stop: %w",
				r.runID, counts.Stopping, len(targets), ErrStopUnanswerable)
		}
	}
	if counts.Cancelled > 0 {
		r.terminalTaskCount += num.ClampInt32(counts.Cancelled)
		r.changes.terminalTaskCountDirty = true
	}

	cancelledAt := now
	r.cancelledAt = &cancelledAt
	if by != "" {
		b := by
		r.cancelledBy = &b
	}
	if reason != "" {
		rs := reason
		r.cancellationReason = &rs
	}
	r.changes.cancelDirty = true
	r.changes.statusDirty = true
	events := []DomainEvent{RunCancelled{ID: r.runID, TenantID: r.tenantID, Name: r.scheduleName, By: by, CancellationReason: reason}}

	if counts.Stopping > 0 {
		r.status = RunStatusCancelling
		r.recordProgress(now)
		return events, nil
	}
	// The cancel path persists the run through cancelDirty (Changes), which
	// writes completed_at with the status; completedDirty stays clear.
	r.status = RunStatusCancelled
	completedAt := r.endTime(now)
	r.completedAt = &completedAt
	return append(events, RunFinalized{ID: r.runID, Name: r.scheduleName, Outcome: RunStatusCancelled}), nil
}

// recordProgress stamps the run's progress clock with now. The clock reads the
// last dispatch or move of a task; FailStalled measures StallAfter from it.
func (r *Run) recordProgress(now time.Time) {
	at := now
	r.lastProgressAt = &at
	r.changes.heartbeatDirty = true
}

// fillSlot marks one more task as terminal in the run's bookkeeping.
func (r *Run) fillSlot() {
	r.terminalTaskCount++
	r.changes.terminalTaskCountDirty = true
}

// dispatchReady dispatches the tasks of r that the success of the task at key
// makes ready: its pending, undispatched downstream tasks whose every in-run
// upstream has succeeded, in key order (dispatch). Only a running run
// dispatches: a cancelling one starts nothing.
func (r *Run) dispatchReady(ctx context.Context, tasks TaskCollection, graph TaskGraph, key topology.NodeKey, d TaskDefaults, now time.Time) ([]DomainEvent, error) {
	if r.status != RunStatusRunning {
		return nil, nil
	}
	candidates, err := graph.ReadyCandidates(ctx, r.runID, r.release.ReleaseID, key)
	if err != nil {
		return nil, fmt.Errorf("read the tasks %s's success may make ready: %w", key, err)
	}
	var ready []readyTask
	for _, c := range candidates {
		if c.Ready() {
			ready = append(ready, readyTask{taskID: c.TaskID, node: c.Node, jobName: c.JobName, spec: c.Spec})
		}
	}
	events, err := r.dispatch(ctx, tasks, ready, d, now)
	if err != nil {
		return nil, fmt.Errorf("dispatch the tasks %s's success made ready: %w", key, err)
	}
	return events, nil
}

// readyTask is a pending, undispatched task of a run that is ready to
// dispatch: its id, its node as the run's release holds it, its Job name and
// the spec its dispatch carries. readyAt is since when a task that holds its
// node's lease has been ready; nil on one that takes no lease.
type readyTask struct {
	taskID  uuid.UUID
	node    topology.Node
	jobName string
	spec    DispatchSpec
	readyAt *time.Time
}

// dispatch dispatches attempt 0 of each ready task of r, in the order given.
// On a writing run each task first claims its node's write lease, and a task
// that gets none waits for it and is not dispatched (takeLeases); a test run
// claims none. Each remaining task is dispatched as dispatchAttemptZero does.
func (r *Run) dispatch(ctx context.Context, tasks TaskCollection, ready []readyTask, d TaskDefaults, now time.Time) ([]DomainEvent, error) {
	if len(ready) == 0 {
		return nil, nil
	}
	if r.writes() {
		leased, err := r.takeLeases(ctx, tasks, ready, now)
		if err != nil {
			return nil, err
		}
		ready = leased
	}
	return r.dispatchAttemptZero(ctx, tasks, ready, d, now)
}

// dispatchAttemptZero makes each task of ready dispatched at now
// (MarkDispatched). Each one it makes dispatched gets its attempt 0, stored
// dispatched, due for its first check and keeping when its task was ready, and
// records a TaskDispatched of attempt 0, in the order given, with its node's
// timeout.
func (r *Run) dispatchAttemptZero(ctx context.Context, tasks TaskCollection, ready []readyTask, d TaskDefaults, now time.Time) ([]DomainEvent, error) {
	if len(ready) == 0 {
		return nil, nil
	}
	ids := make([]uuid.UUID, 0, len(ready))
	for _, t := range ready {
		ids = append(ids, t.taskID)
	}
	stamped, err := tasks.MarkDispatched(ctx, ids, now)
	if err != nil {
		return nil, fmt.Errorf("mark %d ready tasks dispatched: %w", len(ids), err)
	}
	isStamped := make(map[uuid.UUID]bool, len(stamped))
	for _, id := range stamped {
		isStamped[id] = true
	}
	events := make([]DomainEvent, 0, len(stamped))
	attempts := make([]Attempt, 0, len(stamped))
	for _, t := range ready {
		if !isStamped[t.taskID] {
			continue
		}
		timeout := TaskTimeout(t.node, d)
		attempts = append(attempts, dispatchedAttempt(t.taskID, 0, t.jobName, now, timeout, AttemptTelemetry{TaskReadyAt: t.readyAt}))
		events = append(events, r.dispatchEvent(attempts[len(attempts)-1], t.node, t.spec))
	}
	if err := tasks.AddAttempts(ctx, attempts); err != nil {
		return nil, fmt.Errorf("add the first attempts of %d ready tasks: %w", len(attempts), err)
	}
	return events, nil
}

// dispatchedAttempt is attempt n of a task, dispatched at at with timeout, due
// for its first check, and keeping what telemetry holds of its node telemetry.
func dispatchedAttempt(taskID uuid.UUID, n int32, jobName string, at time.Time, timeout time.Duration, telemetry AttemptTelemetry) Attempt {
	return Attempt{TaskID: taskID, Number: n, JobName: jobName, Status: AttemptDispatched, DispatchedAt: &at,
		NextCheckIn: NextCheckAfter(AttemptDispatched, 0), Timeout: timeout, Telemetry: &telemetry}
}

// dispatchEvent records the first send of a, an attempt dispatchedAttempt made
// of the task at node, in r's run, with the task's spec and r's release.
func (r *Run) dispatchEvent(a Attempt, node topology.Node, spec DispatchSpec) TaskDispatched {
	return TaskDispatched{
		ID:              r.runID,
		TenantID:        r.tenantID,
		ScheduleName:    r.scheduleName,
		TaskID:          a.TaskID,
		Attempt:         a.Number,
		KnownStatus:     a.Status,
		Node:            node,
		JobName:         a.JobName,
		Operation:       spec.Operation,
		Reason:          spec.Reason,
		DependentsCheck: spec.DependentsCheck,
		Timeout:         a.Timeout,

		OverridesFullRefreshSetting: spec.OverridesFullRefreshSetting,

		ReleaseID:    r.release.ReleaseID,
		TaskReadyAt:  a.Telemetry.TaskReadyAt,
		DispatchedAt: *a.DispatchedAt,
	}
}

// skipBlocked skips the pending, undispatched tasks of r below the task at
// key, which has failed for good, and counts each one it skips as terminal.
func (r *Run) skipBlocked(ctx context.Context, tasks TaskCollection, graph TaskGraph, key topology.NodeKey) error {
	blocked, err := graph.PendingDescendants(ctx, r.runID, r.release.ReleaseID, key)
	if err != nil {
		return fmt.Errorf("read the tasks %s's failure blocks: %w", key, err)
	}
	skipped, err := tasks.MarkSkipped(ctx, blocked)
	if err != nil {
		return fmt.Errorf("skip the tasks %s's failure blocks: %w", key, err)
	}
	if skipped > 0 {
		r.terminalTaskCount += num.ClampInt32(skipped)
		r.changes.terminalTaskCountDirty = true
	}
	return nil
}

// MarkDispatchTerminal finalizes a run that was created without tasks: a cron
// run whose selection was refused. A benign outcome (no work to do — a test
// run over nodes with no data tests) finalizes the run as `skipped`; any other
// finalizes it as `failed`, with failure as its failure reason. reason is
// recorded on the RunDispatchTerminal side event regardless of outcome. A
// failed run needs a failure reason RunFailureReasons lists: any other is
// refused with ErrInvalidRunFailureReason and r is left as it is. No-op when r
// is already terminal.
func (r *Run) MarkDispatchTerminal(benign bool, failure RunFailureReason, reason string, now time.Time) ([]DomainEvent, error) {
	if !benign && !failure.IsValid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidRunFailureReason, failure)
	}
	if r.IsTerminal() {
		return nil, nil
	}
	outcome := RunStatusFailed
	if benign {
		outcome = RunStatusSkipped
	} else {
		r.failureReason = &failure
	}
	evts := r.finalize(outcome, now)
	side := RunDispatchTerminal{ID: r.runID, Name: r.scheduleName, Reason: reason}
	return append(evts, side), nil
}

// startTime is when a run started at now on run-controller's clock starts: now,
// or its creation when now is before it, as a replica whose clock is behind
// the one that created the run reads.
func (r *Run) startTime(now time.Time) time.Time {
	return latest(now, r.createdAt)
}

// endTime is when a run ended at now on run-controller's clock ends: now, or
// its start (its creation when it never started) when now is before it, as a
// replica whose clock is behind the one that started the run reads. So a run's
// creation, start and end never go backwards, as the runs table checks.
func (r *Run) endTime(now time.Time) time.Time {
	if r.startedAt != nil {
		return latest(now, r.createdAt, *r.startedAt)
	}
	return r.startTime(now)
}

// latest returns the latest of times.
func latest(first time.Time, rest ...time.Time) time.Time {
	out := first
	for _, t := range rest {
		if t.After(out) {
			out = t
		}
	}
	return out
}

func (r *Run) finalize(outcome RunStatus, now time.Time) []DomainEvent {
	r.status = outcome
	completedAt := r.endTime(now)
	r.completedAt = &completedAt
	r.changes.statusDirty = true
	r.changes.completedDirty = true
	evt := RunFinalized{ID: r.runID, Name: r.scheduleName, Outcome: outcome}
	return []DomainEvent{evt}
}

// CanBeRerunSource enforces the eligibility check for a run to serve as a
// rerun source: status must be FAILED or CANCELLED, and at least one task
// must be in a non-SUCCEEDED state. The aggregate orchestrates the predicate
// call itself; application services do not pre-query.
func (r *Run) CanBeRerunSource(ctx context.Context, tasks TaskCollection) error {
	return r.canBeDerivedSource(ctx, tasks, ErrNothingToRerun)
}

// CanBeRebaseSource shares semantics with CanBeRerunSource — same status set,
// same "at least one non-SUCCEEDED" requirement. Returns ErrNothingToRebase
// to give the gRPC adapter a stable error variant for the rebase code path.
func (r *Run) CanBeRebaseSource(ctx context.Context, tasks TaskCollection) error {
	return r.canBeDerivedSource(ctx, tasks, ErrNothingToRebase)
}

// canBeDerivedSource is the shared eligibility predicate behind
// CanBeRerunSource and CanBeRebaseSource: the source must be terminally
// FAILED or CANCELLED and carry at least one non-SUCCEEDED task. nothingErr
// is the kind-specific sentinel (ErrNothingToRerun / ErrNothingToRebase)
// returned when no non-SUCCEEDED task exists, so callers can tell the two
// commands apart.
func (r *Run) canBeDerivedSource(ctx context.Context, tasks TaskCollection, nothingErr error) error {
	if r.status != RunStatusFailed && r.status != RunStatusCancelled {
		return ErrSourceMustBeTerminallyFailedOrCancelled
	}
	has, err := tasks.HasNonSucceeded(ctx, r.runID)
	if err != nil {
		return fmt.Errorf("has non-succeeded: %w", err)
	}
	if !has {
		return nothingErr
	}
	return nil
}

// HasTaskAt is used by StartSingleNodeRun's stale-mode precondition: the
// source run must carry a task at the requested node.
func (r *Run) HasTaskAt(ctx context.Context, tasks TaskCollection, node NodeID) (bool, error) {
	_, err := tasks.GetByNode(ctx, r.runID, node)
	if err == ErrTaskNotFound {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get by node: %w", err)
	}
	return true, nil
}
