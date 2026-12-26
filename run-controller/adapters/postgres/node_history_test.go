//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
)

// attemptsOfRun is what a run's attempts read returns for a run of tenant.
func attemptsOfRun(t *testing.T, db *sqlx.DB, tenant string, runID uuid.UUID) []projection.TaskAttempt {
	t.Helper()
	listed, _, err := postgres.NewTaskAttemptReadRepository(db).ListRunAttempts(context.Background(), tenant, runID, nil, 50, 0)
	require.NoError(t, err)
	return listed
}

// A node's history holds every attempt of each of its tasks, in attempt order,
// and each attempt is the one a run's attempts read returns: a retried task
// shows its failed attempt too, each attempt with what it kept of its node
// telemetry, a refused task shows its refusal, and a task with no attempt yet
// shows none.
func TestNodeRunRepository_List_HoldsEveryAttemptOfEachTask(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	ready := clock.Now()
	retried := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	task := run.TaskIDFor(tenant, retried.r.RunID(), oneClockKey)
	hasMachine := ready.Add(520 * time.Millisecond)
	clock.set(ready.Add(10 * time.Second))
	retried.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptRunning, PodHasMachineAt: &hasMachine,
		PodName: ptr("orders-0-x7k2m"), MachineName: ptr("machine-1")})
	clock.set(ready.Add(time.Minute))
	retried.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptFailed, FailureReason: model.FailureReasonOOMKilled})
	clock.set(ready.Add(2 * time.Minute))
	retried.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 1, Status: run.AttemptSucceeded,
		PodName: ptr("orders-1-b9q4t"), MachineName: ptr("machine-2")})
	clock.set(ready.Add(10 * time.Minute))
	refused := refusedRunOn(t, db, clock, tenant)
	waitingRun, _ := insertTasks(t, db, tenant, map[string]run.TaskStatus{"otable_a": run.TaskStatusPending})

	tasks, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).
		List(context.Background(), "service-1", "e2e_schema", "otable_a", model.OperationRun, 50)

	require.NoError(t, err)
	require.Len(t, tasks, 3, "one per run, newest first")
	assert.Equal(t, []uuid.UUID{waitingRun, refused.RunID(), retried.r.RunID()},
		[]uuid.UUID{tasks[0].ScheduleID, tasks[1].ScheduleID, tasks[2].ScheduleID})

	assert.Empty(t, tasks[0].Attempts, "a task with no attempt yet")

	require.Len(t, tasks[1].Attempts, 1)
	assert.True(t, tasks[1].Attempts[0].Refused)
	assert.Nil(t, tasks[1].Attempts[0].Telemetry)

	require.Len(t, tasks[2].Attempts, 2)
	first, second := tasks[2].Attempts[0], tasks[2].Attempts[1]
	assert.Equal(t, 0, first.Attempt)
	assert.Equal(t, "failed", first.Status)
	assert.Equal(t, "oom_killed", *first.FailureReason)
	assertTime(t, ready, first.Telemetry.TaskReadyAt, "the first attempt's task ready")
	assertTime(t, hasMachine, first.Telemetry.PodHasMachineAt, "the first attempt's pod has its machine")
	assert.Equal(t, "orders-0-x7k2m", first.Telemetry.PodName)
	assert.Equal(t, "machine-1", first.Telemetry.MachineName)
	assertTime(t, ready.Add(time.Minute), first.EndRecordedAt, "the first attempt's end")
	assert.Equal(t, 1, second.Attempt)
	assert.Equal(t, "succeeded", second.Status)
	assert.Nil(t, second.Telemetry.TaskReadyAt, "a retry waits for no lease")
	assert.Equal(t, "orders-1-b9q4t", second.Telemetry.PodName)
	assert.Equal(t, "machine-2", second.Telemetry.MachineName)

	assert.Equal(t, attemptsOfRun(t, db, tenant, refused.RunID()), tasks[1].Attempts)
	assert.Equal(t, attemptsOfRun(t, db, tenant, retried.r.RunID()), tasks[2].Attempts)
}

// The limit counts tasks, not attempts, and two tasks whose runs were created
// at the same moment each keep their own attempts.
func TestNodeRunRepository_List_LimitsTheTasksNotTheirAttempts(t *testing.T) {
	db := newTestDB(t)
	svc, created := "svc-lim-"+uuid.NewString()[:8], time.Now().Add(-time.Minute)
	attemptsOf := map[uuid.UUID][]string{}
	for range 2 {
		task := nodeRunTask(t, db, svc, "sch", "orders", run.TaskStatusSucceeded, 2, 1)
		_, err := db.Exec(`UPDATE runs SET created_at = $2 WHERE run_id = (SELECT run_id FROM tasks WHERE task_id = $1)`, task, created)
		require.NoError(t, err)
		for attempt, status := range []string{"failed", "failed", "succeeded"} {
			insertAttemptRow(t, db, storedAttempt{TaskID: task, Attempt: attempt, Status: status})
			attemptsOf[task] = append(attemptsOf[task], attemptKey(task, attempt))
		}
	}
	older := nodeRunTask(t, db, svc, "sch", "orders", run.TaskStatusSucceeded, 0, 10)
	insertAttemptRow(t, db, storedAttempt{TaskID: older, Status: "succeeded"})
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	newest, err := repo.List(context.Background(), svc, "sch", "orders", model.OperationRun, 1)
	require.NoError(t, err)
	require.Len(t, newest, 1)
	assert.Equal(t, attemptsOf[newest[0].TaskID], attemptKeys(newest[0].Attempts))

	two, err := repo.List(context.Background(), svc, "sch", "orders", model.OperationRun, 2)
	require.NoError(t, err)
	require.Len(t, two, 2, "the older task is past the limit")
	assert.Equal(t, newest[0].TaskID, two[0].TaskID, "tasks created at the same moment keep one order")
	for _, task := range two {
		assert.Equal(t, attemptsOf[task.TaskID], attemptKeys(task.Attempts))
	}
}
