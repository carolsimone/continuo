//go:build integration

package postgres_test

import (
	"context"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
)

// attemptKey names an attempt "<task_id>/<attempt>".
func attemptKey(taskID uuid.UUID, attempt int) string {
	return taskID.String() + "/" + strconv.Itoa(attempt)
}

func attemptKeys(rows []projection.TaskAttempt) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, attemptKey(r.TaskID, r.Attempt))
	}
	return out
}

// attemptRun stores a run of two tasks, the first with attempts 0 and 1 and
// the second with attempt 0, plus another run with one attempt. It returns
// the run, its two tasks and the keys of its attempts in (task_id, attempt)
// order.
func attemptRun(t *testing.T, db *sqlx.DB) (uuid.UUID, []uuid.UUID, []string) {
	t.Helper()
	runID, tasks := newRunWithTasks(t, db, 2)
	_, other := newRunWithTasks(t, db, 1)
	insertAttemptRow(t, db, storedAttempt{TaskID: tasks[0], Attempt: 0, Status: "failed"})
	insertAttemptRow(t, db, storedAttempt{TaskID: tasks[0], Attempt: 1, Status: "running"})
	insertAttemptRow(t, db, storedAttempt{TaskID: tasks[1], Attempt: 0, Status: "succeeded"})
	insertAttemptRow(t, db, storedAttempt{TaskID: other[0], Attempt: 0, Status: "succeeded"})

	want := []string{attemptKey(tasks[0], 0), attemptKey(tasks[0], 1), attemptKey(tasks[1], 0)}
	slices.SortFunc(want, strings.Compare)
	return runID, tasks, want
}

func TestTaskAttemptReadRepository_ListsARunsAttemptsByTaskThenNumber(t *testing.T) {
	db := newTestDB(t)
	runID, tasks, want := attemptRun(t, db)
	at := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)
	_, err := db.Exec(`
		UPDATE task_attempts SET failure_class = 'job', failure_reason = 'oom_killed', exit_code = 137,
		       queued_at = $2, started_at = $2, finished_at = $2, execution_seconds = 4.5,
		       error_message = 'killed', log_s3_key = 'logs/a.log', run_results_uri = 'rr/a.json'
		WHERE task_id = $1 AND attempt = 0`, tasks[0], at)
	require.NoError(t, err)

	rows, total, err := postgres.NewTaskAttemptReadRepository(db).ListRunAttempts(context.Background(), pkgevents.DefaultTenantID, runID, nil, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Equal(t, want, attemptKeys(rows))

	i := slices.Index(attemptKeys(rows), attemptKey(tasks[0], 0))
	got := rows[i]
	assert.Equal(t, "svc", got.ProjectName)
	assert.Equal(t, "failed", got.Status)
	assert.Equal(t, "job-"+tasks[0].String()[:8]+"-0", got.JobName)
	assert.Equal(t, "job", *got.FailureClass)
	assert.Equal(t, "oom_killed", *got.FailureReason)
	assert.Equal(t, 137, *got.ExitCode)
	assert.False(t, got.DispatchedAt.IsZero())
	assert.True(t, at.Equal(*got.QueuedAt))
	assert.True(t, at.Equal(*got.StartedAt))
	assert.True(t, at.Equal(*got.FinishedAt))
	assert.InDelta(t, 4.5, *got.ExecutionSeconds, 1e-9)
	assert.Equal(t, "killed", *got.ErrorMessage)
	assert.Equal(t, "logs/a.log", *got.LogS3Key)
	assert.Equal(t, "rr/a.json", *got.RunResultsURI)

	bare := rows[slices.Index(attemptKeys(rows), attemptKey(tasks[1], 0))]
	assert.Nil(t, bare.FailureClass)
	assert.Nil(t, bare.ExitCode)
	assert.Nil(t, bare.QueuedAt)
	assert.Nil(t, bare.ExecutionSeconds)
	assert.Nil(t, bare.RunResultsURI)
}

func TestTaskAttemptReadRepository_FiltersToOneTask(t *testing.T) {
	db := newTestDB(t)
	runID, tasks, _ := attemptRun(t, db)

	rows, total, err := postgres.NewTaskAttemptReadRepository(db).ListRunAttempts(context.Background(), pkgevents.DefaultTenantID, runID, &tasks[0], 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Equal(t, []string{attemptKey(tasks[0], 0), attemptKey(tasks[0], 1)}, attemptKeys(rows))
}

func TestTaskAttemptReadRepository_PagesWithAStableOrder(t *testing.T) {
	db := newTestDB(t)
	runID, _, want := attemptRun(t, db)
	repo := postgres.NewTaskAttemptReadRepository(db)

	first, total, err := repo.ListRunAttempts(context.Background(), pkgevents.DefaultTenantID, runID, nil, 2, 0)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	second, total, err := repo.ListRunAttempts(context.Background(), pkgevents.DefaultTenantID, runID, nil, 2, 2)
	require.NoError(t, err)
	assert.Equal(t, 3, total)

	assert.Equal(t, want, append(attemptKeys(first), attemptKeys(second)...))
}

// An attempt is read with the moments its stages come from: when its task was
// ready, when its Job was created and its pod got its machine, its own memory
// limit, which a later report that names none leaves, and when
// run-controller recorded its end, which an attempt still going on does not
// have though it has reported. An attempt that keeps no node telemetry is read
// with none.
func TestTaskAttemptReadRepository_ReadsWhenThePartsOfAnAttemptHappened(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	ready := clock.Now()
	f := statusFlow{db: db, tenant: tenant, r: startScheduleRunOn(t, db, clock, tenant, "one-clock", model.OperationRun)}
	task := run.TaskIDFor(tenant, f.r.RunID(), oneClockKey)
	created, hasMachine := ready.Add(120*time.Millisecond), ready.Add(520*time.Millisecond)
	clock.set(ready.Add(10 * time.Second))
	f.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptRunning, JobCreatedAt: &created,
		PodHasMachineAt: &hasMachine, PodName: ptr("orders-x7k2m"), MachineName: ptr("machine-1"), MemoryLimitBytes: ptr(int64(1 << 30))})
	failed := clock.set(ready.Add(time.Minute))
	f.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 0, Status: run.AttemptFailed, FailureReason: model.FailureReasonOOMKilled})
	retryCreated := failed.Add(80 * time.Millisecond)
	clock.set(failed.Add(10 * time.Second))
	f.reportOn(t, clock, run.AttemptReport{TaskID: task, Attempt: 1, Status: run.AttemptQueued, JobCreatedAt: &retryCreated,
		MemoryLimitBytes: ptr(int64(2 << 30))})
	insertAttemptRow(t, db, storedAttempt{TaskID: task, Attempt: 2, Status: "running"})

	rows, _, err := postgres.NewTaskAttemptReadRepository(db).ListRunAttempts(context.Background(), tenant, f.r.RunID(), nil, 50, 0)

	require.NoError(t, err)
	require.Len(t, rows, 3)
	first, retry, keepsNone := rows[0], rows[1], rows[2]
	assertTime(t, ready, &first.DispatchedAt, "the first attempt's dispatch")
	assertTime(t, failed, first.EndRecordedAt, "the first attempt's end")
	require.NotNil(t, first.Telemetry)
	assertTime(t, ready, first.Telemetry.TaskReadyAt, "the first attempt's task ready")
	assertTime(t, created, first.Telemetry.JobCreatedAt, "the first attempt's Job created")
	assertTime(t, hasMachine, first.Telemetry.PodHasMachineAt, "the first attempt's pod has its machine")
	assert.Equal(t, "orders-x7k2m", first.Telemetry.PodName)
	assert.Equal(t, "machine-1", first.Telemetry.MachineName)
	assert.Equal(t, ptr(int64(1<<30)), first.Telemetry.MemoryLimitBytes)

	assertTime(t, failed, &retry.DispatchedAt, "the retry's dispatch")
	assert.Nil(t, retry.EndRecordedAt, "the retry reported, and has not ended")
	require.NotNil(t, retry.Telemetry)
	assert.Nil(t, retry.Telemetry.TaskReadyAt, "a retry waits for no lease")
	assertTime(t, retryCreated, retry.Telemetry.JobCreatedAt, "the retry's Job created")
	assert.Nil(t, retry.Telemetry.PodHasMachineAt)
	assert.Empty(t, retry.Telemetry.PodName)
	assert.Equal(t, ptr(int64(2<<30)), retry.Telemetry.MemoryLimitBytes, "each attempt keeps the limit of its own Job")

	assert.Nil(t, keepsNone.Telemetry)
	for _, a := range rows {
		assert.False(t, a.Refused, "attempt %d was dispatched", a.Attempt)
	}
}

// The attempt 0 of a task its run refused is read as refused, with the end the
// refusal recorded and no node telemetry.
func TestTaskAttemptReadRepository_ReadsARefusedAttemptAsRefused(t *testing.T) {
	db := newTestDB(t)
	tenant := oneNodeSchedule(t, db)
	clock := clockFrom(t, db, -time.Hour)
	r := refusedRunOn(t, db, clock, tenant)

	rows, _, err := postgres.NewTaskAttemptReadRepository(db).ListRunAttempts(context.Background(), tenant, r.RunID(), nil, 50, 0)

	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.True(t, rows[0].Refused)
	assert.Equal(t, "failed", rows[0].Status)
	assertTime(t, clock.Now(), rows[0].EndRecordedAt, "the refusal's end")
	assert.Nil(t, rows[0].Telemetry)
}
