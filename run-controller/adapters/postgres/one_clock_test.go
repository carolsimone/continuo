//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/attemptreconcile"
	"github.com/carolsimone/continuo/run-controller/service/leasewaker"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of this file run run-controller on a clock set far from the
// database's, so a time the database stamped, or compared with its own clock,
// shows as a gap of an hour or more: run-controller writes every time of a
// runs or task_attempts row, and the start of a task's lease wait, from its own
// clock, and compares those times only with its own clock. A test that runs a reconcile pass sets its clock behind
// the database's: the rows the other tests of the shared database write are
// then never due or stalled on it, so none of them can take its row's place
// under a scan's limit.

// setClock is a run-controller clock the test sets: it reads the time the test
// last set, in UTC and truncated to the microsecond, as ports.SystemClock reads
// times (TestOneClock_TheTestClockReadsTimesAsTheSystemClockDoes holds it to
// that).
type setClock struct{ now time.Time }

func (c *setClock) Now() time.Time { return c.now }

// set moves the clock to at and returns the time it now reads.
func (c *setClock) set(at time.Time) time.Time {
	c.now = at.UTC().Truncate(time.Microsecond)
	return c.now
}

// clockFrom returns a clock set offset away from the database's clock.
func clockFrom(t *testing.T, db *sqlx.DB, offset time.Duration) *setClock {
	t.Helper()
	var now time.Time
	require.NoError(t, db.Get(&now, `SELECT now()`))
	c := &setClock{}
	c.set(now.Add(offset))
	return c
}

// The test clock reads times as run-controller's own clock does: in UTC and
// truncated to the microsecond a timestamptz column keeps, so a time it reads
// is the time a row stores.
func TestOneClock_TheTestClockReadsTimesAsTheSystemClockDoes(t *testing.T) {
	set := &setClock{}
	set.set(time.Date(2026, 12, 17, 12, 0, 0, 123456789, time.FixedZone("CET", 3600)))
	for name, clock := range map[string]ports.Clock{"system": ports.SystemClock{}, "set": set} {
		now := clock.Now()
		assert.Equal(t, time.UTC, now.Location(), "the %s clock reads UTC", name)
		assert.Zero(t, now.Nanosecond()%int(time.Microsecond), "the %s clock reads whole microseconds", name)
	}
}

// oneNodeSchedule stores the one-clock schedule, one model, as release rel-1
// of a tenant of its own, and returns the tenant.
func oneNodeSchedule(t *testing.T, db *sqlx.DB) string {
	t.Helper()
	return storeEdges(t, db, "one-clock", nil, "otable_a")
}

const oneClockKey = topology.NodeKey("e2e_schema.otable_a")

// refusedRunOn creates, starts and commits a run of the one-clock schedule of
// tenant whose plan refuses its one task, at the time clock reads. The run is
// deleted when the test ends.
func refusedRunOn(t *testing.T, db *sqlx.DB, clock ports.Clock, tenant string) *run.Run {
	t.Helper()
	ctx := context.Background()
	r, err := run.NewPendingRun(tenant, uuid.New(), "one-clock", run.KindCron, nil, identity.SystemUserID, model.OperationRun,
		run.ReleaseStamp{ReleaseID: "rel-1", PromotionSeq: 1}, clock.Now())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM runs WHERE run_id = $1`, r.RunID())
	})
	inUoWOn(t, db, clock, func(u *postgres.PostgresUnitOfWork) {
		require.NoError(t, u.Run().SaveRun(ctx, r))
		g, err := u.Topology().ScheduleGraph(ctx, tenant, "rel-1", "one-clock")
		require.NoError(t, err)
		plan := runplan.Plan{Tasks: []runplan.PlannedTask{{Key: oneClockKey, Reason: "refused",
			Refusal: model.FailureReasonSeedFullRefreshDisabled}}}
		_, err = r.Start(ctx, u.TaskCollection(tenant), plan, g, testTaskDefaults, u.Clock().Now())
		require.NoError(t, err)
		require.NoError(t, u.Run().SaveRun(ctx, r))
	})
	return r
}

type runTimes struct {
	Status        string     `db:"status"`
	FailureReason *string    `db:"failure_reason"`
	CreatedAt     time.Time  `db:"created_at"`
	StartedAt     *time.Time `db:"started_at"`
	CompletedAt   *time.Time `db:"completed_at"`
}

func runTimesOf(t *testing.T, db *sqlx.DB, runID uuid.UUID) runTimes {
	t.Helper()
	var row runTimes
	require.NoError(t, db.Get(&row, `
		SELECT status, failure_reason, created_at, started_at, completed_at FROM runs WHERE run_id = $1`, runID))
	return row
}

type attemptTimes struct {
	DispatchedAt    time.Time  `db:"dispatched_at"`
	LastReportAt    *time.Time `db:"last_report_at"`
	NextCheckAt     *time.Time `db:"next_check_at"`
	StopRequestedAt *time.Time `db:"stop_requested_at"`
	ChecksSent      int        `db:"checks_sent"`
}

func attemptTimesOf(t *testing.T, db *sqlx.DB, tenant string, runID uuid.UUID, n int32) attemptTimes {
	t.Helper()
	var row attemptTimes
	require.NoError(t, db.Get(&row, `
		SELECT dispatched_at, last_report_at, next_check_at, stop_requested_at, checks_sent
		FROM task_attempts WHERE tenant_id = $1 AND task_id = $2 AND attempt = $3`,
		tenant, run.TaskIDFor(tenant, runID, oneClockKey), n))
	return row
}

// assertTime asserts that got holds the time want.
func assertTime(t *testing.T, want time.Time, got *time.Time, column string) {
	t.Helper()
	if !assert.NotNil(t, got, "%s is NULL", column) {
		return
	}
	assert.Truef(t, want.Equal(*got), "%s: want %s, got %s", column, want.UTC(), got.UTC())
}

// passOn runs one pass of the attempt reconcile of tenant on clock.
func passOn(t *testing.T, db *sqlx.DB, clock *setClock, tenant string, metrics noRunMetricsWithCancelling) {
	t.Helper()
	loop := attemptreconcile.New(scopedUoWOn(db, clock, tenant), testTaskDefaults, metrics, nil, discardLogger())
	require.NoError(t, loop.Pass(context.Background()))
}

// noRunMetricsWithCancelling counts nothing but the cancelling gauges, which it
// keeps.
type noRunMetricsWithCancelling struct {
	noRunMetrics
	seen *cancellingSeen
}

type cancellingSeen struct{ total, overdue int }

func (m noRunMetricsWithCancelling) RunsCancelling(total, overdue int) {
	if m.seen != nil {
		m.seen.total, m.seen.overdue = total, overdue
	}
}

// A run created, started and ended by a run-controller whose clock is an hour
// ahead of the database's keeps its creation, start and end at that clock's
// times.
func TestOneClock_ARunEndedByAClockAheadOfTheDatabaseEndsAtThatClocksTime(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, time.Hour)
	created := clock.Now()
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}

	ended := clock.set(created.Add(time.Minute))
	f.reportOn(t, clock, run.AttemptReport{TaskID: run.TaskIDFor(tenant, f.r.RunID(), oneClockKey), Attempt: 0,
		Status: run.AttemptSucceeded})

	row := runTimesOf(t, db, f.r.RunID())
	assert.Equal(t, string(run.RunStatusSucceeded), row.Status)
	assertTime(t, created, &row.CreatedAt, "created_at")
	assertTime(t, created, row.StartedAt, "started_at")
	assertTime(t, ended, row.CompletedAt, "completed_at")
}

// Two run-controller replicas read two clocks. A run one replica created and
// another, a second behind it, started and ended keeps its times in the order
// the runs table checks: it starts and ends when it was created.
func TestOneClock_ARunStartedAndEndedByAReplicaBehindItsCreatorKeepsItsTimesInOrder(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	creator := clockFrom(t, db, time.Hour)
	created := creator.Now()
	other := &setClock{}
	other.set(created.Add(-time.Second))
	r, err := run.NewPendingRun(tenant, uuid.New(), "one-clock", run.KindCron, nil, identity.SystemUserID, model.OperationRun,
		run.ReleaseStamp{ReleaseID: "rel-1", PromotionSeq: 1}, created)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM run_controller_outbox WHERE aggregate_id = $1`, r.RunID())
		_, _ = db.ExecContext(context.Background(), `DELETE FROM runs WHERE run_id = $1`, r.RunID())
	})
	inUoWOn(t, db, creator, func(u *postgres.PostgresUnitOfWork) {
		require.NoError(t, u.Run().SaveRun(ctx, r))
	})

	inUoWOn(t, db, other, func(u *postgres.PostgresUnitOfWork) {
		loaded, err := u.Run().LoadRunForUpdate(ctx, tenant, r.RunID())
		require.NoError(t, err)
		g, err := u.Topology().ScheduleGraph(ctx, tenant, "rel-1", "one-clock")
		require.NoError(t, err)
		plan, err := runplan.WholeSchedule{Operation: model.OperationRun}.Select(g)
		require.NoError(t, err)
		events, err := loaded.Start(ctx, u.TaskCollection(tenant), plan, g, testTaskDefaults, u.Clock().Now())
		require.NoError(t, err)
		require.NoError(t, u.Run().SaveRun(ctx, loaded))
		require.NoError(t, u.Outbox().Append(ctx, events, uuid.Nil))
	})
	f := statusFlow{db: db, tenant: tenant, r: r}
	other.set(created.Add(-500 * time.Millisecond))
	f.reportOn(t, other, run.AttemptReport{TaskID: run.TaskIDFor(tenant, r.RunID(), oneClockKey), Attempt: 0,
		Status: run.AttemptSucceeded})

	row := runTimesOf(t, db, r.RunID())
	assert.Equal(t, string(run.RunStatusSucceeded), row.Status)
	assertTime(t, created, &row.CreatedAt, "created_at")
	assertTime(t, created, row.StartedAt, "started_at")
	assertTime(t, created, row.CompletedAt, "completed_at")
}

// Every time run-controller writes on an attempt is its clock's: the dispatch
// of attempt 0 and of a retry, each report, a question and a stop request, and
// the next check each of them moves, which is its window after that time.
func TestOneClock_AnAttemptsTimesAreRunControllersClock(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	start := clock.Now()
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	task := run.TaskIDFor(tenant, f.r.RunID(), oneClockKey)

	first := attemptTimesOf(t, db, tenant, f.r.RunID(), 0)
	assertTime(t, start, &first.DispatchedAt, "attempt 0 dispatched_at")
	assert.Nil(t, first.LastReportAt, "no report yet")
	assertTime(t, start.Add(5*time.Minute), first.NextCheckAt, "attempt 0 next_check_at")

	running := clock.set(start.Add(time.Minute))
	f.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptRunning})
	first = attemptTimesOf(t, db, tenant, f.r.RunID(), 0)
	assertTime(t, running, first.LastReportAt, "attempt 0 last_report_at")
	assertTime(t, running.Add(30*time.Minute), first.NextCheckAt, "attempt 0 next_check_at once running")

	failed := clock.set(start.Add(2 * time.Minute))
	f.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptFailed,
		FailureReason: model.FailureReasonOOMKilled})
	first = attemptTimesOf(t, db, tenant, f.r.RunID(), 0)
	assertTime(t, failed, first.LastReportAt, "attempt 0 last_report_at once failed")
	assert.Nil(t, first.NextCheckAt, "an ended attempt is never asked about")
	retry := attemptTimesOf(t, db, tenant, f.r.RunID(), 1)
	assertTime(t, failed, &retry.DispatchedAt, "attempt 1 dispatched_at")
	assertTime(t, failed.Add(5*time.Minute), retry.NextCheckAt, "attempt 1 next_check_at")

	asked := clock.set(failed.Add(5 * time.Minute))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	retry = attemptTimesOf(t, db, tenant, f.r.RunID(), 1)
	assert.Equal(t, 1, retry.ChecksSent, "the retry was due, so it was asked about")
	assertTime(t, asked.Add(10*time.Minute), retry.NextCheckAt, "attempt 1 next_check_at once asked")

	cancelled := clock.set(asked.Add(time.Minute))
	cancelRunOn(t, db, clock, f.r)
	retry = attemptTimesOf(t, db, tenant, f.r.RunID(), 1)
	assertTime(t, cancelled, retry.StopRequestedAt, "attempt 1 stop_requested_at")
	assertTime(t, cancelled.Add(5*time.Minute), retry.NextCheckAt, "attempt 1 next_check_at once asked to stop")
}

// A task waits for its node's lease since the moment it was ready on
// run-controller's clock. Its dispatch ends the wait, and its attempt 0 keeps
// that moment, so the attempt tells how long its task waited.
func TestOneClock_ALeaseWaitIsRunControllersClock(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	free := clock.Now()
	holder := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	holderTask := run.TaskIDFor(tenant, holder.r.RunID(), oneClockKey)

	ready := clock.set(free.Add(time.Minute))
	waiter, err := run.NewSingleNodeRun(tenant, uuid.New(), "one-clock-again", model.OperationRun, nil, identity.SystemUserID,
		run.ReleaseStamp{ReleaseID: "rel-1", PromotionSeq: 1}, ready)
	require.NoError(t, err)
	startRunOn(t, db, clock, waiter, "one-clock")
	waiterTask := run.TaskIDFor(tenant, waiter.RunID(), oneClockKey)
	assertTime(t, ready, waitOf(t, db, waiterTask).Since, "lease_wait_since")

	clock.set(free.Add(2 * time.Minute))
	holder.reportOn(t, clock, run.AttemptReport{TaskID: holderTask, Attempt: 0, Status: run.AttemptSucceeded})
	granted := clock.set(free.Add(3 * time.Minute))
	metrics := &leaseMetrics{}
	require.NoError(t, leasewaker.New(scopedUoWOn(db, clock, tenant), testTaskDefaults, metrics, discardLogger()).Pass(ctx))

	assert.Equal(t, leaseWait{Status: run.TaskStatusDispatched}, waitOf(t, db, waiterTask), "the dispatch ends the wait")
	assert.Equal(t, []time.Duration{2 * time.Minute}, metrics.granted, "the wait the metric counts")
	inUoWOn(t, db, clock, func(u *postgres.PostgresUnitOfWork) {
		for name, want := range map[string]struct {
			task                uuid.UUID
			ready, dispatchedAt time.Time
		}{
			"the task whose lease was free": {holderTask, free, free},
			"the task that waited":          {waiterTask, ready, granted},
		} {
			a, found, err := u.TaskCollection(tenant).LoadAttempt(ctx, want.task, 0)
			require.NoError(t, err, name)
			require.True(t, found, name)
			require.NotNil(t, a.Telemetry, name)
			assertTime(t, want.ready, a.Telemetry.TaskReadyAt, name+": task ready")
			assertTime(t, want.dispatchedAt, a.DispatchedAt, name+": dispatch")
		}
	})
}

// The attempt 0 a refusal stores, never dispatched, is stored at the refusal's
// time on run-controller's clock.
func TestOneClock_ARefusedAttemptIsStoredAtRunControllersTime(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, time.Hour)
	refused := clock.Now()
	r := refusedRunOn(t, db, clock, tenant)

	a := attemptTimesOf(t, db, tenant, r.RunID(), 0)
	assertTime(t, refused, &a.DispatchedAt, "dispatched_at")
	assertTime(t, refused, a.LastReportAt, "last_report_at")
	assert.Nil(t, a.NextCheckAt)
	row := runTimesOf(t, db, r.RunID())
	assert.Equal(t, string(run.RunStatusFailed), row.Status, "with its one task refused, the run fails at once")
	assertTime(t, refused, row.CompletedAt, "completed_at")
}

// An attempt is asked about once run-controller's clock reaches its next
// check, and not a second before; a stop is asked again the same way.
func TestOneClock_AnAttemptIsDueAtItsNextCheckOnRunControllersClock(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	start := clock.Now()
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}

	clock.set(start.Add(5*time.Minute - time.Second))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	assert.Equal(t, 0, attemptTimesOf(t, db, tenant, f.r.RunID(), 0).ChecksSent, "a second before its check, the attempt is not due")
	clock.set(start.Add(5 * time.Minute))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	assert.Equal(t, 1, attemptTimesOf(t, db, tenant, f.r.RunID(), 0).ChecksSent, "at its check, the attempt is asked about")

	cancelled := clock.set(start.Add(6 * time.Minute))
	cancelRunOn(t, db, clock, f.r)
	clock.set(cancelled.Add(5*time.Minute - time.Second))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	assert.Equal(t, 0, attemptTimesOf(t, db, tenant, f.r.RunID(), 0).ChecksSent, "a second before its check, the stop is not asked again")
	clock.set(cancelled.Add(5 * time.Minute))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	assert.Equal(t, 1, attemptTimesOf(t, db, tenant, f.r.RunID(), 0).ChecksSent, "at its check, the stop is asked again")
}

// A run with nothing in flight is stalled once its last progress is more than
// five minutes old on run-controller's clock, and not at five minutes.
func TestOneClock_ARunStallsFiveMinutesAfterItsLastProgressOnRunControllersClock(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	start := clock.Now()
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	// A defect leaves the run's one task undispatched, so nothing is in flight.
	_, err := db.Exec(`UPDATE tasks SET status = 'pending', dispatched_at = NULL WHERE run_id = $1`, f.r.RunID())
	require.NoError(t, err)

	clock.set(start.Add(run.StallAfter))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	assert.Equal(t, string(run.RunStatusRunning), runTimesOf(t, db, f.r.RunID()).Status, "five minutes without progress is not yet stalled")

	clock.set(start.Add(run.StallAfter + time.Second))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{})
	row := runTimesOf(t, db, f.r.RunID())
	assert.Equal(t, string(run.RunStatusFailed), row.Status)
	require.NotNil(t, row.FailureReason)
	assert.Equal(t, string(run.RunFailureStalled), *row.FailureReason)
}

// A cancel is overdue once it is more than fifteen minutes old on
// run-controller's clock. The clock is thirty days behind the database's, so
// the cancels other tests of the shared database make are never overdue on it.
func TestOneClock_ACancelIsOverdueFifteenMinutesAfterItOnRunControllersClock(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -30*24*time.Hour)
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	f.reportOn(t, clock, run.AttemptReport{TaskID: run.TaskIDFor(tenant, f.r.RunID(), oneClockKey), Attempt: 0,
		Status: run.AttemptRunning})
	cancelled := clock.Now()
	cancelRunOn(t, db, clock, f.r)

	seen := &cancellingSeen{}
	clock.set(cancelled.Add(attemptreconcile.CancelOverdueAfter))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{seen: seen})
	assert.Zero(t, seen.overdue, "a cancel fifteen minutes old is not yet overdue")

	clock.set(cancelled.Add(attemptreconcile.CancelOverdueAfter + time.Second))
	passOn(t, db, clock, tenant, noRunMetricsWithCancelling{seen: seen})
	assert.Equal(t, 1, seen.overdue, "the run's cancel is overdue")
}

// The database stamps no time of a run or an attempt: a row written without
// its creation or dispatch time is refused, so no writer can fall back to the
// database's clock.
func TestOneClock_TheDatabaseStampsNoTimeOfARunOrAnAttempt(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRun(t, db, tenant, "one-clock", model.OperationRun)}

	runID := uuid.New()
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM runs WHERE run_id = $1`, runID) })
	_, err := db.Exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, status) VALUES ($1, $2, 'one-clock', 'succeeded')`,
		tenant, runID)
	assertNotNullViolation(t, err, "created_at")

	_, err = db.Exec(`INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status) VALUES ($1, $2, 5, 'job', 'dispatched')`,
		tenant, run.TaskIDFor(tenant, f.r.RunID(), oneClockKey))
	assertNotNullViolation(t, err, "dispatched_at")
}

func assertNotNullViolation(t *testing.T, err error, column string) {
	t.Helper()
	var pqErr *pq.Error
	if !assert.ErrorAs(t, err, &pqErr, "a row without %s is refused", column) {
		return
	}
	assert.Equal(t, pqerror.NotNullViolation, pqErr.Code)
	assert.Equal(t, column, pqErr.Column)
}
