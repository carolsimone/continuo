package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNodeRunRepository_List seeds two scheduler runs (cron + rerun) each with a
// task on (svc, sch, tbl), one extra task on (svc, sch, other) that must be
// excluded, and one execution per task.  It verifies ordering (rerun first),
// field projection, and that the unrelated task is filtered out.
func TestNodeRunRepository_List(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	nodeRunRepo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-nr-" + uuid.New().String()[:8]
	sch := "sch-" + uuid.New().String()[:8]
	tbl := "tbl-" + uuid.New().String()[:8]
	other := "other-" + uuid.New().String()[:8]

	// --- scheduler 1: cron, succeeded ---
	sched1ID := uuid.New()
	sched1 := &postgres.RunRow{
		TenantID:     pkgevents.DefaultTenantID,
		ScheduleID:   sched1ID,
		ScheduleName: sch,
		Status:       run.RunStatusSucceeded,
		Kind:         "cron",
		CreatedAt:    time.Now().Add(-2 * time.Minute),
	}
	require.NoError(t, schedRepo.Create(ctx, sched1))
	defer db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sched1ID)

	// task1: on the target node
	task1ID := uuid.New()
	task1 := &postgres.TaskRow{
		TenantID:    pkgevents.DefaultTenantID,
		TaskID:      task1ID,
		ScheduleID:  sched1ID,
		ProjectName: svc,
		SchemaName:  sch,
		TableName:   tbl,
		JobName:     "job-1",
		Status:      run.TaskStatusSucceeded,
		Attempt:     0,
		MaxRetries:  3,
		ImageTag:    "v1",
		CreatedAt:   time.Now().Add(-2 * time.Minute),
	}
	require.NoError(t, taskRepo.Create(ctx, task1))
	defer db.ExecContext(ctx, "DELETE FROM tasks WHERE task_id = $1", task1ID)

	// attempt 0 of task1
	insertAttemptRow(t, db, storedAttempt{
		TaskID:     task1ID,
		Status:     "succeeded",
		StartedAt:  ptrTime(time.Now().Add(-90 * time.Second)),
		FinishedAt: ptrTime(time.Now().Add(-60 * time.Second)),
	})

	// extra task on (svc, sch, other) — must NOT appear in results
	taskExtraID := uuid.New()
	taskExtra := &postgres.TaskRow{
		TenantID:    pkgevents.DefaultTenantID,
		TaskID:      taskExtraID,
		ScheduleID:  sched1ID,
		ProjectName: svc,
		SchemaName:  sch,
		TableName:   other,
		JobName:     "job-extra",
		Status:      run.TaskStatusSucceeded,
		Attempt:     0,
		MaxRetries:  3,
		ImageTag:    "vx",
		CreatedAt:   time.Now().Add(-2 * time.Minute),
	}
	require.NoError(t, taskRepo.Create(ctx, taskExtra))
	defer db.ExecContext(ctx, "DELETE FROM tasks WHERE task_id = $1", taskExtraID)

	// --- scheduler 2: rerun (source = sched1), failed — created more recently ---
	sched2ID := uuid.New()
	sched2 := &postgres.RunRow{
		TenantID:     pkgevents.DefaultTenantID,
		ScheduleID:   sched2ID,
		ScheduleName: sch,
		Status:       run.RunStatusFailed,
		Kind:         "rerun",
		SourceRunID:  &sched1ID,
		CreatedAt:    time.Now().Add(-1 * time.Minute),
	}
	require.NoError(t, schedRepo.Create(ctx, sched2))
	defer db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sched2ID)

	// task2: on the target node, rerun
	task2ID := uuid.New()
	errMsg := "boom"
	task2 := &postgres.TaskRow{
		TenantID:    pkgevents.DefaultTenantID,
		TaskID:      task2ID,
		ScheduleID:  sched2ID,
		ProjectName: svc,
		SchemaName:  sch,
		TableName:   tbl,
		JobName:     "job-2",
		Status:      run.TaskStatusFailed,
		Attempt:     1,
		MaxRetries:  3,
		ImageTag:    "v2",
		CreatedAt:   time.Now().Add(-1 * time.Minute),
	}
	require.NoError(t, taskRepo.Create(ctx, task2))
	defer db.ExecContext(ctx, "DELETE FROM tasks WHERE task_id = $1", task2ID)

	// attempt 1 of task2 (with error_message)
	insertAttemptRow(t, db, storedAttempt{
		TaskID:       task2ID,
		Attempt:      1,
		Status:       "failed",
		StartedAt:    ptrTime(time.Now().Add(-50 * time.Second)),
		FinishedAt:   ptrTime(time.Now().Add(-30 * time.Second)),
		ErrorMessage: &errMsg,
	})

	// --- query ---
	rows, err := nodeRunRepo.List(ctx, svc, sch, tbl, "run", 50)
	require.NoError(t, err)
	require.Len(t, rows, 2, "expected exactly 2 rows for (svc, sch, tbl)")

	// ordered by runs.created_at DESC: sched2 (rerun) first
	assert.Equal(t, sched2ID, rows[0].ScheduleID)
	assert.Equal(t, "rerun", rows[0].Kind)
	assert.Equal(t, "v2", rows[0].ImageTag)
	latest := rows[0].LatestAttempt()
	require.NotNil(t, latest)
	assert.NotNil(t, latest.StartedAt)
	assert.NotNil(t, latest.FinishedAt)
	require.NotNil(t, latest.ErrorMessage)
	assert.Equal(t, "boom", *latest.ErrorMessage)
	assert.Equal(t, 1, rows[0].Attempt)

	assert.Equal(t, sched1ID, rows[1].ScheduleID)
	assert.Equal(t, "cron", rows[1].Kind)
}

// A task with no task_attempts row is a row of the node's history with no
// latest attempt.
func TestNodeRunRepository_List_TaskWithoutExecution(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	nodeRunRepo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-noe-" + uuid.New().String()[:8]
	sch := "sch-" + uuid.New().String()[:8]
	tbl := "tbl-" + uuid.New().String()[:8]

	schedID := uuid.New()
	sched := &postgres.RunRow{
		TenantID:     pkgevents.DefaultTenantID,
		ScheduleID:   schedID,
		ScheduleName: sch,
		Status:       run.RunStatusRunning,
		Kind:         "cron",
		CreatedAt:    time.Now(),
	}
	require.NoError(t, schedRepo.Create(ctx, sched))
	defer db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", schedID)

	taskID := uuid.New()
	task := &postgres.TaskRow{
		TenantID:    pkgevents.DefaultTenantID,
		TaskID:      taskID,
		ScheduleID:  schedID,
		ProjectName: svc,
		SchemaName:  sch,
		TableName:   tbl,
		JobName:     "job-pending",
		Status:      run.TaskStatusPending,
		Attempt:     0,
		MaxRetries:  3,
		ImageTag:    "v1",
		CreatedAt:   time.Now(),
	}
	require.NoError(t, taskRepo.Create(ctx, task))
	defer db.ExecContext(ctx, "DELETE FROM tasks WHERE task_id = $1", taskID)

	// No task_attempts row inserted.

	rows, err := nodeRunRepo.List(ctx, svc, sch, tbl, "run", 50)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Nil(t, rows[0].LatestAttempt())
}

// TestNodeRunRepository_List_NoMatch verifies that querying for a node identity
// with no data returns an empty slice and no error.
func TestNodeRunRepository_List_NoMatch(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	nodeRunRepo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	rows, err := nodeRunRepo.List(ctx, "nonexistent-svc", "nonexistent-sch", "nonexistent-tbl", "run", 50)
	require.NoError(t, err)
	assert.Empty(t, rows)
}

func ptrTime(t time.Time) *time.Time { return &t }

// storedAttempt is one task_attempts row a test stores. Attempt is the 0-based
// attempt number; unset facts stay NULL.
type storedAttempt struct {
	TaskID           uuid.UUID
	Attempt          int
	Status           string
	StartedAt        *time.Time
	FinishedAt       *time.Time
	ExecutionSeconds *float64
	ErrorMessage     *string
	LogS3Key         *string
	RunResultsURI    *string
	FailureClass     *string
	FailureReason    *string
}

// insertAttemptRow stores row, named after its task and attempt. It registers
// no cleanup of its own: the row is deleted with its task through the
// task_attempts foreign key's ON DELETE CASCADE.
func insertAttemptRow(t testing.TB, db *sqlx.DB, row storedAttempt) {
	t.Helper()
	_, err := db.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, started_at, finished_at, execution_seconds,
		                           error_message, log_s3_key, run_results_uri, failure_class, failure_reason, dispatched_at)
		VALUES ((SELECT tenant_id FROM tasks WHERE task_id = $1), $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		row.TaskID, row.Attempt, fmt.Sprintf("job-%s-%d", row.TaskID.String()[:8], row.Attempt), row.Status,
		row.StartedAt, row.FinishedAt, row.ExecutionSeconds,
		row.ErrorMessage, row.LogS3Key, row.RunResultsURI, row.FailureClass, row.FailureReason, time.Now())
	require.NoError(t, err)
}

// nodeRunTask stores a run created ageMin minutes ago holding one task of
// svc.sch.tbl in status at attempt, and returns the task's id.
func nodeRunTask(t *testing.T, db *sqlx.DB, svc, sch, tbl string, status run.TaskStatus, attempt, ageMin int) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	at := time.Now().Add(-time.Duration(ageMin) * time.Minute)
	sid, tid := uuid.New(), uuid.New()
	require.NoError(t, postgres.NewRunRepository(db, discardLogger()).Create(ctx, &postgres.RunRow{
		TenantID:   pkgevents.DefaultTenantID,
		ScheduleID: sid, ScheduleName: sch, Status: run.RunStatusSucceeded, Kind: "cron",
		CreatedAt: at,
	}))
	t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
	require.NoError(t, postgres.NewTaskCollection(db, discardLogger()).Create(ctx, &postgres.TaskRow{
		TenantID: pkgevents.DefaultTenantID,
		TaskID:   tid, ScheduleID: sid, ProjectName: svc, SchemaName: sch, TableName: tbl,
		JobName: "j", Status: status, Attempt: attempt, MaxRetries: 3, ImageTag: "v1", CreatedAt: at,
	}))
	return tid
}

// A task's latest attempt is its attempt of the highest number, with that
// attempt's facts and, for a failed attempt, its failure class and reason; an
// earlier attempt's facts are never read as the latest's.
func TestNodeRunRepository_List_CarriesTheLatestAttemptsFacts(t *testing.T) {
	db := newTestDB(t)
	svc, sch := "svc-la-"+uuid.NewString()[:8], "sch"
	now := time.Now().UTC().Truncate(time.Millisecond)
	logA, logB, logFailed := "logs/a", "logs/b", "logs/failed"
	results, boom := "s3://results/b", "boom"
	class, reason := "task", "exit_code"

	// X: attempt 0 failed, attempt 1 succeeded.
	x := nodeRunTask(t, db, svc, sch, "x", run.TaskStatusSucceeded, 1, 10)
	insertAttemptRow(t, db, storedAttempt{TaskID: x, Attempt: 0, Status: "failed", LogS3Key: &logA,
		StartedAt: ptrTime(now.Add(-9 * time.Minute)), FinishedAt: ptrTime(now.Add(-8 * time.Minute)),
		ErrorMessage: &boom, FailureClass: &class, FailureReason: &reason})
	insertAttemptRow(t, db, storedAttempt{TaskID: x, Attempt: 1, Status: "succeeded", LogS3Key: &logB, RunResultsURI: &results,
		StartedAt: ptrTime(now.Add(-6 * time.Minute)), FinishedAt: ptrTime(now.Add(-5 * time.Minute))})
	// Y: its latest (only) attempt failed with a class and a reason.
	y := nodeRunTask(t, db, svc, sch, "y", run.TaskStatusFailed, 0, 5)
	insertAttemptRow(t, db, storedAttempt{TaskID: y, Attempt: 0, Status: "failed", LogS3Key: &logFailed,
		StartedAt: ptrTime(now.Add(-4 * time.Minute)), FinishedAt: ptrTime(now.Add(-3 * time.Minute)),
		ErrorMessage: &boom, FailureClass: &class, FailureReason: &reason})

	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	gotX, err := repo.List(context.Background(), svc, sch, "x", "run", 50)
	require.NoError(t, err)
	require.Len(t, gotX, 1)
	assert.Equal(t, 1, gotX[0].Attempt)
	latestX := gotX[0].LatestAttempt()
	require.NotNil(t, latestX)
	assert.Equal(t, svc, latestX.ProjectName)
	assert.Equal(t, 1, latestX.Attempt)
	require.NotNil(t, latestX.LogS3Key)
	assert.Equal(t, logB, *latestX.LogS3Key)
	require.NotNil(t, latestX.RunResultsURI)
	assert.Equal(t, results, *latestX.RunResultsURI)
	require.NotNil(t, latestX.StartedAt)
	assert.True(t, now.Add(-6*time.Minute).Equal(*latestX.StartedAt), "started at attempt 1's start: %v", latestX.StartedAt)
	require.NotNil(t, latestX.FinishedAt)
	assert.True(t, now.Add(-5*time.Minute).Equal(*latestX.FinishedAt), "finished at attempt 1's finish: %v", latestX.FinishedAt)
	assert.Nil(t, latestX.ErrorMessage)
	assert.Nil(t, latestX.FailureClass)
	assert.Nil(t, latestX.FailureReason)

	gotY, err := repo.List(context.Background(), svc, sch, "y", "run", 50)
	require.NoError(t, err)
	require.Len(t, gotY, 1)
	assert.Equal(t, 0, gotY[0].Attempt)
	latestY := gotY[0].LatestAttempt()
	require.NotNil(t, latestY)
	require.NotNil(t, latestY.FailureClass)
	assert.Equal(t, class, *latestY.FailureClass)
	require.NotNil(t, latestY.FailureReason)
	assert.Equal(t, reason, *latestY.FailureReason)
	require.NotNil(t, latestY.ErrorMessage)
	assert.Equal(t, boom, *latestY.ErrorMessage)
}

// A node's median and 95th percentile read each task's succeeded attempt only:
// a task that failed after 100 s adds no duration, a task whose 100 s attempt
// failed before a 10 s attempt succeeded adds 10, and a task with two succeeded
// attempts adds one duration. One very slow run moves the 95th percentile, not
// the median.
func TestNodeRunRepository_ListNodes_Durations(t *testing.T) {
	start := time.Now().UTC().Add(-time.Hour)
	attempt := func(task uuid.UUID, n int, status string, sec int) storedAttempt {
		return storedAttempt{TaskID: task, Attempt: n, Status: status,
			StartedAt: ptrTime(start), FinishedAt: ptrTime(start.Add(time.Duration(sec) * time.Second))}
	}
	listOne := func(t *testing.T, db *sqlx.DB, svc string) *projection.NodeSummary {
		t.Helper()
		nodes, _, err := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger()).ListNodes(context.Background(), "", svc, "", false, 50, 0)
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		return nodes[0]
	}

	t.Run("a failed task contributes nothing", func(t *testing.T) {
		db := newTestDB(t)
		svc, sch, tbl := "svc-dur-"+uuid.NewString()[:8], "sch", "orders"
		liveTables(t, db, svc, sch, tbl)
		failed := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusFailed, 0, 20)
		insertAttemptRow(t, db, attempt(failed, 0, "failed", 100))
		succeeded := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 0, 10)
		insertAttemptRow(t, db, attempt(succeeded, 0, "succeeded", 10))

		n := listOne(t, db, svc)
		assert.Equal(t, 10, n.MedianDurationSec)
		assert.Equal(t, 10, n.P95DurationSec)
	})

	t.Run("a task that failed then succeeded contributes its succeeded attempt", func(t *testing.T) {
		db := newTestDB(t)
		svc, sch, tbl := "svc-dur-"+uuid.NewString()[:8], "sch", "orders"
		liveTables(t, db, svc, sch, tbl)
		task := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 1, 10)
		insertAttemptRow(t, db, attempt(task, 0, "failed", 100))
		insertAttemptRow(t, db, attempt(task, 1, "succeeded", 10))

		n := listOne(t, db, svc)
		assert.Equal(t, 10, n.MedianDurationSec)
		assert.Equal(t, 10, n.P95DurationSec)
	})

	t.Run("a task with two succeeded attempts counts once", func(t *testing.T) {
		db := newTestDB(t)
		svc, sch, tbl := "svc-dur-"+uuid.NewString()[:8], "sch", "orders"
		liveTables(t, db, svc, sch, tbl)
		once := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 0, 20)
		insertAttemptRow(t, db, attempt(once, 0, "succeeded", 10))
		twice := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 1, 10)
		insertAttemptRow(t, db, attempt(twice, 0, "succeeded", 30))
		insertAttemptRow(t, db, attempt(twice, 1, "succeeded", 30))

		// Two durations, 10 s and 30 s: counting the second task twice would
		// make the median and the 95th percentile 30.
		n := listOne(t, db, svc)
		assert.Equal(t, 20, n.MedianDurationSec)
		assert.Equal(t, 29, n.P95DurationSec)
	})

	t.Run("one very slow run does not move the median", func(t *testing.T) {
		db := newTestDB(t)
		svc, sch, tbl := "svc-dur-"+uuid.NewString()[:8], "sch", "orders"
		liveTables(t, db, svc, sch, tbl)
		for i, sec := range []int{10, 10, 10, 100} {
			task := nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 0, 10+i)
			insertAttemptRow(t, db, attempt(task, 0, "succeeded", sec))
		}

		// The average is 33; the 95th percentile interpolates between the two
		// longest.
		n := listOne(t, db, svc)
		assert.Equal(t, 10, n.MedianDurationSec)
		assert.Equal(t, 86, n.P95DurationSec)
	})
}

// TestNodeRunRepository_ListNodes_AggregatesAndFilters seeds two nodes under the
// same project and asserts the node-list aggregates, ordering (newest last_run_at
// first), the project filter, and the exact table-name search filter.
func TestNodeRunRepository_ListNodes_AggregatesAndFilters(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()

	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-ln-" + uuid.New().String()[:8]
	sch := "an"
	tblA := "fct_orders"
	tblB := "stg_customers"
	liveTables(t, db, svc, sch, tblA, tblB)

	seed := func(table string, schedStatus run.RunStatus, taskStatus run.TaskStatus, retry int, ageMin int, durSec int) {
		sid := uuid.New()
		require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
			TenantID:   pkgevents.DefaultTenantID,
			ScheduleID: sid, ScheduleName: sch, Status: schedStatus, Kind: "cron",
			CreatedAt: time.Now().Add(-time.Duration(ageMin) * time.Minute),
		}))
		t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
		tid := uuid.New()
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   tid, ScheduleID: sid, ProjectName: svc, SchemaName: sch, TableName: table,
			JobName: "j", Status: taskStatus, Attempt: retry, MaxRetries: 3,
			ImageTag:  "v1",
			CreatedAt: time.Now().Add(-time.Duration(ageMin) * time.Minute),
		}))
		start := time.Now().Add(-time.Duration(ageMin) * time.Minute)
		end := start.Add(time.Duration(durSec) * time.Second)
		insertAttemptRow(t, db, storedAttempt{
			TaskID: tid, Attempt: retry, Status: string(taskStatus),
			StartedAt: ptrTime(start), FinishedAt: ptrTime(end),
		})
	}

	// node A: 2 runs, 1 succeeded + 1 failed (50% success), one flaky (attempt>0); durations count the succeeded attempt only (10s)
	seed(tblA, run.RunStatusSucceeded, run.TaskStatusSucceeded, 0, 30, 10)
	seed(tblA, run.RunStatusFailed, run.TaskStatusFailed, 1, 5, 30) // most recent for A
	// node B: 1 run, succeeded, duration 4s — most recent overall
	seed(tblB, run.RunStatusSucceeded, run.TaskStatusSucceeded, 0, 2, 4)

	nodes, total, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Len(t, nodes, 2)

	assert.Equal(t, tblB, nodes[0].TableName) // B (2m) before A (5m)
	assert.Equal(t, tblA, nodes[1].TableName)

	a := nodes[1]
	assert.Equal(t, 2, a.RunCount)
	assert.Equal(t, 50, a.SuccessRatePct)
	assert.Equal(t, 10, a.MedianDurationSec) // only the succeeded task's 10s counts; the failed task's 30s does not
	assert.Equal(t, 10, a.P95DurationSec)
	assert.Equal(t, 50, a.FlakyRatePct) // 1 of 2 runs had attempt>0
	assert.Equal(t, "failed", a.LastStatus)

	none, total2, err := repo.ListNodes(ctx, "", "no-such-svc", "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 0, total2)
	assert.Empty(t, none)

	hit, total3, err := repo.ListNodes(ctx, "fct_orders", svc, "", false, 50, 0) // exact table-name match
	require.NoError(t, err)
	assert.Equal(t, 1, total3)
	require.Len(t, hit, 1)
	assert.Equal(t, tblA, hit[0].TableName)
}

// TestNodeRunRepository_ListNodes_PerNodeStatusIsolation verifies the aggregate
// keys off tasks.status, NOT runs.status.
func TestNodeRunRepository_ListNodes_PerNodeStatusIsolation(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-iso-" + uuid.New().String()[:8]
	liveTables(t, db, svc, "an", "ok_node")
	sid := uuid.New()
	require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
		TenantID:   pkgevents.DefaultTenantID,
		ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusFailed, Kind: "cron",
		CreatedAt: time.Now().Add(-time.Minute),
	}))
	t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
	require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
		TenantID: pkgevents.DefaultTenantID,
		TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an", TableName: "ok_node",
		JobName: "j", Status: run.TaskStatusSucceeded, MaxRetries: 3, ImageTag: "v",
		CreatedAt: time.Now().Add(-time.Minute),
	}))

	nodes, _, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Equal(t, 100, nodes[0].SuccessRatePct, "node task succeeded => 100% despite failed schedule")
	assert.Equal(t, "succeeded", nodes[0].LastStatus)
}

// TestNodeRunRepository_ListNodes_Paging asserts limit/offset slice the result
// while total_count stays the full match count.
func TestNodeRunRepository_ListNodes_Paging(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-pg-" + uuid.New().String()[:8]
	tables := []string{"t" + uuid.New().String()[:8], "t" + uuid.New().String()[:8], "t" + uuid.New().String()[:8]}
	liveTables(t, db, svc, "an", tables...)
	for i := 0; i < 3; i++ {
		sid := uuid.New()
		require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
			TenantID:   pkgevents.DefaultTenantID,
			ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusSucceeded, Kind: "cron",
			CreatedAt: time.Now().Add(-time.Duration(i) * time.Minute),
		}))
		t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an",
			TableName: tables[i], JobName: "j", Status: run.TaskStatusSucceeded,
			MaxRetries: 3, ImageTag: "v",
			CreatedAt: time.Now().Add(-time.Duration(i) * time.Minute),
		}))
	}

	page1, total, err := repo.ListNodes(ctx, "", svc, "", false, 2, 0)
	require.NoError(t, err)
	assert.Equal(t, 3, total)
	assert.Len(t, page1, 2)

	page2, _, err := repo.ListNodes(ctx, "", svc, "", false, 2, 2)
	require.NoError(t, err)
	assert.Len(t, page2, 1)

	seen := map[string]bool{}
	for _, n := range append(page1, page2...) {
		seen[n.TableName] = true
	}
	assert.Len(t, seen, 3, "page1 and page2 must be disjoint and cover all 3 nodes")
}

// TestNodeRunRepository_ListNodes_StablePagingOnTiedLastRun seeds many nodes
// under one scheduler so they share runs.created_at (identical
// last_run_at). Paging must stay disjoint and complete.
func TestNodeRunRepository_ListNodes_StablePagingOnTiedLastRun(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-tie-" + uuid.New().String()[:8]
	sid := uuid.New()
	require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
		TenantID:   pkgevents.DefaultTenantID,
		ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusSucceeded, Kind: "cron",
		CreatedAt: time.Now().Add(-time.Minute),
	}))
	t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
	// 5 distinct nodes all under the SAME scheduler => identical last_run_at
	tables := make([]string, 5)
	for i := range tables {
		tables[i] = "t" + uuid.New().String()[:8]
	}
	liveTables(t, db, svc, "an", tables...)
	for i := 0; i < 5; i++ {
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an",
			TableName: tables[i], JobName: "j", Status: run.TaskStatusSucceeded,
			MaxRetries: 3, ImageTag: "v", CreatedAt: time.Now().Add(-time.Minute),
		}))
	}
	seen := map[string]int{}
	for off := 0; off < 5; off += 2 {
		page, total, err := repo.ListNodes(ctx, "", svc, "", false, 2, off)
		require.NoError(t, err)
		assert.Equal(t, 5, total)
		for _, n := range page {
			seen[n.TableName]++
		}
	}
	assert.Len(t, seen, 5, "all 5 tied-last_run nodes appear exactly once across pages")
	for tbl, c := range seen {
		assert.Equal(t, 1, c, "node %s appeared %d times", tbl, c)
	}
}

// TestNodeRunRepository_ListNodes_SkippedCountsTerminal verifies skipped counts
// as terminal: succeeded + skipped => 50% (not 100%).
func TestNodeRunRepository_ListNodes_SkippedCountsTerminal(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())
	svc := "svc-skip-" + uuid.New().String()[:8]
	liveTables(t, db, svc, "an", "n")
	mk := func(taskStatus run.TaskStatus, ageMin int) {
		sid := uuid.New()
		require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
			TenantID:   pkgevents.DefaultTenantID,
			ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusSucceeded, Kind: "cron",
			CreatedAt: time.Now().Add(-time.Duration(ageMin) * time.Minute),
		}))
		t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an", TableName: "n",
			JobName: "j", Status: taskStatus, MaxRetries: 3, ImageTag: "v",
			CreatedAt: time.Now().Add(-time.Duration(ageMin) * time.Minute),
		}))
	}
	mk(run.TaskStatusSucceeded, 10)
	mk(run.TaskStatusSkipped, 5)
	nodes, _, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	assert.Equal(t, 50, nodes[0].SuccessRatePct, "succeeded+skipped => 1/2 = 50%")
}

// TestNodeRunRepository_ListNodes_ExactTableMatch verifies the search term is an
// EXACT (case-insensitive) match on the table name: "fct_orders" returns only
// "fct_orders", never a substring sibling ("fctxorders") or a suffixed variant
// ("fct_orders_v2").
func TestNodeRunRepository_ListNodes_ExactTableMatch(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())
	svc := "svc-exact-" + uuid.New().String()[:8]
	liveTables(t, db, svc, "an", "fct_orders", "fctxorders", "fct_orders_v2")
	mk := func(table string) {
		sid := uuid.New()
		require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
			TenantID:   pkgevents.DefaultTenantID,
			ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusSucceeded, Kind: "cron",
			CreatedAt: time.Now().Add(-time.Minute),
		}))
		t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an", TableName: table,
			JobName: "j", Status: run.TaskStatusSucceeded, MaxRetries: 3, ImageTag: "v",
			CreatedAt: time.Now().Add(-time.Minute),
		}))
	}
	mk("fct_orders")
	mk("fctxorders")    // substring sibling — must NOT match
	mk("fct_orders_v2") // suffixed variant — must NOT match

	hit, total, err := repo.ListNodes(ctx, "fct_orders", svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, total, "exact match -> only fct_orders, not fctxorders or fct_orders_v2")
	require.Len(t, hit, 1)
	assert.Equal(t, "fct_orders", hit[0].TableName)

	// match is case-insensitive
	hitCI, totalCI, err := repo.ListNodes(ctx, "FCT_ORDERS", svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, totalCI)
	require.Len(t, hitCI, 1)
	assert.Equal(t, "fct_orders", hitCI[0].TableName)
}

// historyTask stores, for tenant, a run holding one succeeded run task on the
// node project.schema.table, whatever release holds the node. The run goes
// with the tenant's runs when the test ends.
func historyTask(t *testing.T, db *sqlx.DB, tenant, project, schema, table string) {
	t.Helper()
	runID := uuid.New()
	_, err := db.Exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, status, operation, created_at)
		VALUES ($1, $2, 'history', 'succeeded', 'run', $3)`, tenant, runID, time.Now())
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name,
	                                    job_name, status, max_retries, operation, node_key)
		VALUES ($1, $2, $3, $4, $5, $6, 'j', 'succeeded', 3, 'run', $7)`,
		tenant, uuid.New(), runID, project, schema, table, schema+"."+table)
	require.NoError(t, err)
}

// nameSuggestionTenant stores a tenant whose live release holds the built
// nodes svc-a.an.orders (scheduled, ran), svc-a.an.customers and
// svc-a.marts.customers (one name in two schemas), the dormant
// svc-a.an.dormant_never that never ran, and svc-b.an.revenue; besides those
// it holds a dbt test of svc-a and an unknown-external table. An older release that is not live holds svc-a.an.dropped,
// which ran, and svc-c.an.gone. It returns the tenant.
func nameSuggestionTenant(t *testing.T, db *sqlx.DB) string {
	t.Helper()
	tenant := liveTenant(t, db,
		liveNode{project: "svc-a", schema: "an", table: "orders", nodeType: "dbt-model", schedule: "daily"},
		liveNode{project: "svc-a", schema: "an", table: "customers", nodeType: "dbt-model", schedule: "daily"},
		liveNode{project: "svc-a", schema: "marts", table: "customers", nodeType: "dbt-snapshot", schedule: "daily"},
		liveNode{project: "svc-a", schema: "an", table: "dormant_never", nodeType: "python-node"},
		liveNode{project: "svc-b", schema: "an", table: "revenue", nodeType: "dbt-seed", schedule: "seed"},
		liveNode{project: "svc-a", schema: "an", table: "not_null_orders_id", nodeType: "dbt-test", testCount: intPtr(1)},
		liveNode{project: "svc-t", schema: "an", table: "only_a_test", nodeType: "dbt-test", testCount: intPtr(1)},
		liveNode{schema: "raw", table: "events", nodeType: "unknown-external"},
	)
	storeLiveNodes(t, db, tenant, "rel-old", 1,
		liveNode{project: "svc-a", schema: "an", table: "dropped", nodeType: "dbt-model", schedule: "daily"},
		liveNode{project: "svc-c", schema: "an", table: "gone", nodeType: "dbt-model", schedule: "daily"},
	)
	historyTask(t, db, tenant, "svc-a", "an", "orders")
	historyTask(t, db, tenant, "svc-a", "an", "dropped")
	historyTask(t, db, tenant, "svc-c", "an", "gone")
	return tenant
}

// The name suggestions are the tables of the nodes the node list lists: every
// node of the live release that continuo builds, a dormant node that never ran
// included, one name per table across schemas, in byte order, of one project
// when one is given. A dbt test, an unknown-external table and a node only an older release holds, whatever runs it had, are never
// suggested, and neither is another tenant's node.
func TestNodeRunRepository_ListNodeNames(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	tenant := nameSuggestionTenant(t, db)
	other := liveTenant(t, db, liveNode{project: "svc-a", schema: "an", table: "theirs", nodeType: "dbt-model"})
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())

	names, err := repo.ListNodeNames(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"customers", "dormant_never", "orders", "revenue"}, names)

	namesA, err := repo.ListNodeNames(ctx, "svc-a")
	require.NoError(t, err)
	assert.Equal(t, []string{"customers", "dormant_never", "orders"}, namesA)

	namesB, err := repo.ListNodeNames(ctx, "svc-b")
	require.NoError(t, err)
	assert.Equal(t, []string{"revenue"}, namesB)

	gone, err := repo.ListNodeNames(ctx, "svc-c")
	require.NoError(t, err)
	assert.Empty(t, gone, "a project only an older release holds has no name")

	theirs, err := postgres.NewNodeRunRepository(db, other, discardLogger()).ListNodeNames(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"theirs"}, theirs, "each tenant reads its own live release")

	none, err := postgres.NewNodeRunRepository(db, "nodes-no-release-"+uuid.NewString()[:8], discardLogger()).ListNodeNames(ctx, "")
	require.NoError(t, err)
	assert.Empty(t, none, "a tenant with no live release has no node")
}

// The projects are those of the nodes the node list lists, a project whose
// only node never ran included, each once. A project with only a dbt test and
// a project only an older release holds are not listed, and neither is
// another tenant's project.
func TestNodeRunRepository_ListNodeProjects(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	tenant := nameSuggestionTenant(t, db)
	other := liveTenant(t, db, liveNode{project: "svc-theirs", schema: "an", table: "theirs", nodeType: "dbt-model"})

	projects, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).ListNodeProjects(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"svc-a", "svc-b"}, projects)

	theirs, err := postgres.NewNodeRunRepository(db, other, discardLogger()).ListNodeProjects(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"svc-theirs"}, theirs)
}

// TestNodeRunRepository_ListNodeProjects_ByteOrderRegardlessOfLocale verifies
// the project and name lists are sorted by byte value, not by the database's
// collation. A locale collation such as en_US ignores '-', so it would put
// "svca" before "svc-z"; byte order puts '-' (0x2d) before 'a' (0x61).
func TestNodeRunRepository_ListNodeProjects_ByteOrderRegardlessOfLocale(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	tenant := liveTenant(t, db,
		liveNode{project: "svca", schema: "an", table: "tablea", nodeType: "dbt-model"},
		liveNode{project: "svc-z", schema: "an", table: "table-z", nodeType: "dbt-model"},
	)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())

	projects, err := repo.ListNodeProjects(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"svc-z", "svca"}, projects)

	names, err := repo.ListNodeNames(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"table-z", "tablea"}, names)
}

// TestNodeRunRepository_ListNodes_EmptyPageKeepsTotal verifies an empty page
// (offset beyond the end) still returns the true total_count.
func TestNodeRunRepository_ListNodes_EmptyPageKeepsTotal(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	schedRepo := postgres.NewRunRepository(db, discardLogger())
	taskRepo := postgres.NewTaskCollection(db, discardLogger())
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())
	svc := "svc-emp-" + uuid.New().String()[:8]
	tables := []string{"t" + uuid.New().String()[:8], "t" + uuid.New().String()[:8], "t" + uuid.New().String()[:8]}
	liveTables(t, db, svc, "an", tables...)
	for i := 0; i < 3; i++ {
		sid := uuid.New()
		require.NoError(t, schedRepo.Create(ctx, &postgres.RunRow{
			TenantID:   pkgevents.DefaultTenantID,
			ScheduleID: sid, ScheduleName: "s", Status: run.RunStatusSucceeded, Kind: "cron",
			CreatedAt: time.Now().Add(-time.Duration(i) * time.Minute),
		}))
		t.Cleanup(func() { db.ExecContext(ctx, "DELETE FROM runs WHERE run_id = $1", sid) })
		require.NoError(t, taskRepo.Create(ctx, &postgres.TaskRow{
			TenantID: pkgevents.DefaultTenantID,
			TaskID:   uuid.New(), ScheduleID: sid, ProjectName: svc, SchemaName: "an",
			TableName: tables[i], JobName: "j", Status: run.TaskStatusSucceeded,
			MaxRetries: 3, ImageTag: "v", CreatedAt: time.Now().Add(-time.Duration(i) * time.Minute),
		}))
	}
	page, total, err := repo.ListNodes(ctx, "", svc, "", false, 2, 5) // offset past the 3 rows
	require.NoError(t, err)
	assert.Empty(t, page)
	assert.Equal(t, 3, total, "total_count must survive an empty page")
}

// A node run reports the node's content hash and type in the run's own release,
// not in the live release, and neither when the run names no release: the runs
// from before a dbt model became a Python node keep dbt-model.
func TestNodeRunRepository_ContentHashAndNodeTypeComeFromTheRunsRelease(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	tenant := "default"
	oldRelease := "rel-" + uuid.NewString()
	liveRelease := "rel-" + uuid.NewString()
	table := "hash_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	key := "raw." + table
	base := time.Now().UnixMicro()

	// insertRelease stores a release holding the node under a given content
	// hash and type, and removes it (with its nodes) when the test ends.
	insertRelease := func(release string, promotionSeq int64, contentHash, nodeType string) {
		_, err := db.Exec(`INSERT INTO topology_releases (tenant_id, release_id, promotion_seq, topology_uri, topology_sha256) VALUES ($1, $2, $3, 's3://b/k', 'x')`, tenant, release, promotionSeq)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, _ = db.Exec(`DELETE FROM topology_releases WHERE tenant_id = $1 AND release_id = $2`, tenant, release)
		})
		_, err = db.Exec(`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name, table_name, node_type, content_hash)
			VALUES ($1, $2, $3, $3, 'svc', 'raw', $4, $5, $6)`, tenant, release, key, table, nodeType, contentHash)
		require.NoError(t, err)
	}
	insertRelease(oldRelease, base, "sha256:h1", "dbt-model")
	insertRelease(liveRelease, base+1, "sha256:h2", "python-node")

	// The newer release is the live one; whatever live row the tenant had is
	// put back when the test ends.
	var prior struct {
		ReleaseID    string `db:"release_id"`
		PromotionSeq int64  `db:"promotion_seq"`
	}
	hadPrior := db.GetContext(ctx, &prior, `SELECT release_id, promotion_seq FROM live_release WHERE tenant_id = $1`, tenant) == nil
	_, err := db.Exec(`
		INSERT INTO live_release (tenant_id, release_id, promotion_seq, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (tenant_id) DO UPDATE SET release_id = EXCLUDED.release_id, promotion_seq = EXCLUDED.promotion_seq`,
		tenant, liveRelease, base+1)
	require.NoError(t, err)
	t.Cleanup(func() {
		if hadPrior {
			_, _ = db.Exec(`UPDATE live_release SET release_id = $2, promotion_seq = $3 WHERE tenant_id = $1`, tenant, prior.ReleaseID, prior.PromotionSeq)
			return
		}
		_, _ = db.Exec(`DELETE FROM live_release WHERE tenant_id = $1`, tenant)
	})

	stamped := readRun(t, db, tenant, "hash-"+uuid.NewString()[:8], &oldRelease, nil, "succeeded", true)
	newest := readRun(t, db, tenant, "hash-"+uuid.NewString()[:8], &liveRelease, nil, "succeeded", true)
	legacy := readRun(t, db, tenant, "hash-"+uuid.NewString()[:8], nil, nil, "succeeded", true)
	readTask(t, db, stamped, table, "succeeded")
	readTask(t, db, newest, table, "succeeded")
	readTask(t, db, legacy, table, "succeeded")

	rows, err := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger()).List(ctx, "svc", "raw", table, "run", 50)
	require.NoError(t, err)
	hashes, types := map[uuid.UUID]string{}, map[uuid.UUID]string{}
	for _, r := range rows {
		hashes[r.ScheduleID], types[r.ScheduleID] = r.ContentHash, r.NodeType
	}
	assert.Equal(t, map[uuid.UUID]string{stamped: "sha256:h1", newest: "sha256:h2", legacy: ""}, hashes)
	assert.Equal(t, map[uuid.UUID]string{stamped: "dbt-model", newest: "python-node", legacy: ""}, types)
}

// declaredNode is one node a stored release declares: its project, schema and
// table, and the task timeout in seconds it declares (nil when it declares
// none).
type declaredNode struct {
	project, schema, table string
	timeoutSeconds         *int
}

// storeRelease stores a release holding nodes and removes it (with its nodes)
// when the test ends.
func storeRelease(t *testing.T, db *sqlx.DB, release string, promotionSeq int64, nodes ...declaredNode) {
	t.Helper()
	const tenant = "default"
	_, err := db.Exec(`INSERT INTO topology_releases (tenant_id, release_id, promotion_seq, topology_uri, topology_sha256) VALUES ($1, $2, $3, 's3://b/k', 'x')`, tenant, release, promotionSeq)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM topology_releases WHERE tenant_id = $1 AND release_id = $2`, tenant, release)
	})
	for _, n := range nodes {
		key := n.schema + "." + n.table
		_, err = db.Exec(`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name, table_name, node_type, timeout_seconds)
			VALUES ($1, $2, $3, $3, $4, $5, $6, 'dbt-model', $7)`, tenant, release, key, n.project, n.schema, n.table, n.timeoutSeconds)
		require.NoError(t, err)
	}
}

// makeLive points the default tenant's live_release at release and puts back
// whatever it pointed at when the test ends.
func makeLive(t *testing.T, db *sqlx.DB, release string, promotionSeq int64) {
	t.Helper()
	makeLiveRestoring(t, db, "default", release, promotionSeq)
}

// makeLiveRestoring points tenant's live_release at release and puts back
// whatever it pointed at when the test ends.
func makeLiveRestoring(t *testing.T, db *sqlx.DB, tenant, release string, promotionSeq int64) {
	t.Helper()
	var prior struct {
		ReleaseID    string `db:"release_id"`
		PromotionSeq int64  `db:"promotion_seq"`
	}
	hadPrior := db.GetContext(context.Background(), &prior, `SELECT release_id, promotion_seq FROM live_release WHERE tenant_id = $1`, tenant) == nil
	_, err := db.Exec(`
		INSERT INTO live_release (tenant_id, release_id, promotion_seq, updated_at) VALUES ($1, $2, $3, now())
		ON CONFLICT (tenant_id) DO UPDATE SET release_id = EXCLUDED.release_id, promotion_seq = EXCLUDED.promotion_seq`,
		tenant, release, promotionSeq)
	require.NoError(t, err)
	t.Cleanup(func() {
		if hadPrior {
			_, _ = db.Exec(`UPDATE live_release SET release_id = $2, promotion_seq = $3 WHERE tenant_id = $1`, tenant, prior.ReleaseID, prior.PromotionSeq)
			return
		}
		_, _ = db.Exec(`DELETE FROM live_release WHERE tenant_id = $1`, tenant)
	})
}

func timeoutOf(rows []*projection.NodeSummary) map[string]*int {
	out := map[string]*int{}
	for _, r := range rows {
		out[r.TableName] = r.TimeoutSeconds
	}
	return out
}

// A node's node-list row carries the timeout the live release declares for it:
// an older release's value never shows, and a node declaring none reports
// none.
func TestNodeRunRepository_ListNodes_CarriesTheLiveReleasesTimeout(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-to-" + uuid.NewString()[:8]
	sch := "an"
	tblA, tblB := "tmo_a", "tmo_b"
	base := time.Now().UnixMicro()
	oldRelease, liveRelease := "rel-"+uuid.NewString(), "rel-"+uuid.NewString()

	ptr := func(v int) *int { return &v }
	storeRelease(t, db, oldRelease, base,
		declaredNode{svc, sch, tblA, ptr(600)}, declaredNode{svc, sch, tblB, ptr(900)})
	storeRelease(t, db, liveRelease, base+1,
		declaredNode{svc, sch, tblA, ptr(7200)}, declaredNode{svc, sch, tblB, nil})
	makeLive(t, db, liveRelease, base+1)

	nodeRunTask(t, db, svc, sch, tblA, run.TaskStatusSucceeded, 0, 5)
	nodeRunTask(t, db, svc, sch, tblB, run.TaskStatusSucceeded, 0, 6)

	rows, total, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 2, total, "joining the live release must not change the node-list count")
	assert.Equal(t, map[string]*int{tblA: ptr(7200), tblB: nil}, timeoutOf(rows))
}

// A node with runs that the live release no longer holds drops off the node
// list by rule: the list holds the live release's nodes, so a node only an
// older release held is neither listed nor counted, whatever runs it had.
func TestListNodes_LeavesOutANodeTheLiveReleaseDropped(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-to-" + uuid.NewString()[:8]
	sch := "an"
	held, dropped := "tmo_held", "tmo_dropped"
	base := time.Now().UnixMicro()
	oldRelease, liveRelease := "rel-"+uuid.NewString(), "rel-"+uuid.NewString()

	ptr := func(v int) *int { return &v }
	storeRelease(t, db, oldRelease, base, declaredNode{svc, sch, held, ptr(300)}, declaredNode{svc, sch, dropped, ptr(1800)})
	storeRelease(t, db, liveRelease, base+1, declaredNode{svc, sch, held, ptr(300)})
	makeLive(t, db, liveRelease, base+1)

	nodeRunTask(t, db, svc, sch, held, run.TaskStatusSucceeded, 0, 6)
	nodeRunTask(t, db, svc, sch, dropped, run.TaskStatusSucceeded, 0, 5) // the newest run is the dropped node's

	rows, total, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	assert.Equal(t, map[string]*int{held: ptr(300)}, timeoutOf(rows))

	none, total, err := repo.ListNodes(ctx, dropped, svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, none)
}

// Two nodes of the live release that share a project, schema and table (they
// differ only in node key) still make one node-list row.
func TestNodeRunRepository_ListNodes_NodesSharingATableStayOneRow(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	repo := postgres.NewNodeRunRepository(db, pkgevents.DefaultTenantID, discardLogger())

	svc := "svc-to-" + uuid.NewString()[:8]
	sch, tbl := "an", "tmo_shared"
	base := time.Now().UnixMicro()
	liveRelease := "rel-" + uuid.NewString()

	storeRelease(t, db, liveRelease, base, declaredNode{svc, sch, tbl, nil})
	_, err := db.Exec(`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name, table_name, node_type, timeout_seconds)
		VALUES ('default', $1, 'seed.shared', 'seed.shared', $2, $3, $4, 'dbt-seed', 1200)`, liveRelease, svc, sch, tbl)
	require.NoError(t, err)
	makeLive(t, db, liveRelease, base)

	nodeRunTask(t, db, svc, sch, tbl, run.TaskStatusSucceeded, 0, 5)

	rows, total, err := repo.ListNodes(ctx, "", svc, "", false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	require.NotNil(t, rows[0].TimeoutSeconds)
	assert.Equal(t, 1200, *rows[0].TimeoutSeconds)
}

// A node's history shows, on a run whose task waits for the node's lease, the
// reason, when it began waiting and the run whose task holds the node in the
// tenant the repository reads; the holding run's own row waits on no run. A
// lease on the same node key in another tenant is not read.
func TestNodeRunRepository_List_ShowsALeaseWaitAndItsHolder(t *testing.T) {
	db := newTestDB(t)
	tenant, otherTenant := leaseTenant(t, db), leaseTenant(t, db)
	tbl := "w" + uuid.NewString()[:8]
	holderRun := readRun(t, db, tenant, "cron-"+uuid.NewString()[:8], nil, nil, "running", false)
	holder := readTask(t, db, holderRun, tbl, "running")
	require.NoError(t, insertLease(db, tenant, "raw."+tbl, holder, holderRun))
	waitingRun := readRun(t, db, tenant, "single-"+uuid.NewString()[:8], nil, nil, "running", false)
	waiter := readTask(t, db, waitingRun, tbl, "pending")
	since := time.Date(2026, 10, 24, 10, 5, 0, 0, time.UTC)
	waitForLease(t, db, waiter, since)

	rows, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).List(context.Background(), "svc", "raw", tbl, "run", 50)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	other, err := postgres.NewNodeRunRepository(db, otherTenant, discardLogger()).List(context.Background(), "svc", "raw", tbl, "run", 50)
	require.NoError(t, err)
	assert.Empty(t, other, "another tenant's repository reads none of this tenant's tasks")
	byTask := map[uuid.UUID]*projection.NodeRun{}
	for _, r := range rows {
		byTask[r.TaskID] = r
	}

	waiting := byTask[waiter]
	assert.Equal(t, run.WaitReasonNodeLease, waiting.WaitReason)
	require.NotNil(t, waiting.WaitingOnRunID)
	assert.Equal(t, holderRun, *waiting.WaitingOnRunID)
	require.NotNil(t, waiting.WaitingSince)
	assert.True(t, since.Equal(*waiting.WaitingSince))

	holding := byTask[holder]
	assert.Empty(t, holding.WaitReason)
	assert.Nil(t, holding.WaitingOnRunID, "the holder waits on no run")
	assert.Nil(t, holding.WaitingSince)
}

// liveTables stores a release of the default tenant holding one dbt model of
// project svc and schema schema per table, each with one data test and no
// schedule, and makes it the live release until the test ends.
func liveTables(t *testing.T, db *sqlx.DB, svc, schema string, tables ...string) {
	t.Helper()
	release, seq := "rel-"+uuid.NewString(), time.Now().UnixMicro()
	nodes := make([]liveNode, 0, len(tables))
	for _, table := range tables {
		nodes = append(nodes, liveNode{project: svc, schema: schema, table: table, nodeType: "dbt-model", testCount: intPtr(1)})
	}
	storeLiveNodes(t, db, "default", release, seq, nodes...)
	makeLive(t, db, release, seq)
}

// liveNode is one node a node-list test stores in a release: its identity,
// its type as stored, its schedule, its data-test count and its declared
// timeout (nil when unknown or undeclared).
type liveNode struct {
	project, schema, table string
	nodeType, schedule     string
	testCount, timeout     *int
}

// storeLiveNodes stores release of tenant at promotionSeq holding nodes, each
// under node key schema.table, and removes it (with its nodes) when the test
// ends.
func storeLiveNodes(t *testing.T, db *sqlx.DB, tenant, release string, promotionSeq int64, nodes ...liveNode) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO topology_releases (tenant_id, release_id, promotion_seq, topology_uri, topology_sha256)
		VALUES ($1, $2, $3, 's3://b/k', 'x')`, tenant, release, promotionSeq)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM topology_releases WHERE tenant_id = $1 AND release_id = $2`, tenant, release)
	})
	for _, n := range nodes {
		key := n.schema + "." + n.table
		_, err = db.Exec(`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name,
		                                             table_name, node_type, schedule_name, test_count, timeout_seconds)
			VALUES ($1, $2, $3, $3, $4, $5, $6, $7, $8, $9, $10)`,
			tenant, release, key, n.project, n.schema, n.table, n.nodeType, n.schedule, n.testCount, n.timeout)
		require.NoError(t, err)
	}
}

// nodeListTenant returns a tenant no other test uses whose live release
// holds nodes, each of project svc and schema an. The tenant's runs and
// releases are deleted when the test ends.
func nodeListTenant(t *testing.T, db *sqlx.DB, nodes ...liveNode) string {
	t.Helper()
	for i := range nodes {
		nodes[i].project, nodes[i].schema = "svc", "an"
	}
	return liveTenant(t, db, nodes...)
}

// liveTenant returns a tenant no other test uses whose live release, rel-live
// at promotion seq 2, holds nodes as given. The tenant's runs and releases
// are deleted when the test ends.
func liveTenant(t *testing.T, db *sqlx.DB, nodes ...liveNode) string {
	t.Helper()
	tenant := "nodes-" + uuid.NewString()[:8]
	storeLiveNodes(t, db, tenant, "rel-live", 2, nodes...)
	// registered after the release's own cleanup, so it runs first and frees
	// the release the live pointer refers to
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM runs WHERE tenant_id = $1`, tenant)
		_, _ = db.Exec(`DELETE FROM live_release WHERE tenant_id = $1`, tenant)
	})
	_, err := db.Exec(`INSERT INTO live_release (tenant_id, release_id, promotion_seq, updated_at) VALUES ($1, 'rel-live', 2, now())`, tenant)
	require.NoError(t, err)
	return tenant
}

// nodeListTask stores, for tenant, a run of operation op created ageMin
// minutes ago holding one task of op on the node svc.an.table, in status, and
// returns when the run was created, at the precision Postgres stores.
func nodeListTask(t *testing.T, db *sqlx.DB, tenant, table, op string, status run.TaskStatus, ageMin int) time.Time {
	t.Helper()
	at := time.Now().Add(-time.Duration(ageMin) * time.Minute).Truncate(time.Microsecond)
	runID := uuid.New()
	_, err := db.Exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at, operation)
		VALUES ($1, $2, 'nodes', 'succeeded', $3, $4)`, tenant, runID, at, op)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO tasks (tenant_id, task_id, run_id, created_at, project_name, schema_name, table_name,
	                                    job_name, status, max_retries, operation, node_key)
		VALUES ($1, $2, $3, $4, 'svc', 'an', $5, 'j', $6, 3, $7, $8)`,
		tenant, uuid.New(), runID, at, table, string(status), op, "an."+table)
	require.NoError(t, err)
	return at
}

// intPtr returns a pointer to v.
func intPtr(v int) *int { return &v }

// tablesOf returns the table of each row, in order.
func tablesOf(rows []*projection.NodeSummary) []string {
	tables := make([]string, 0, len(rows))
	for _, r := range rows {
		tables = append(tables, r.TableName)
	}
	return tables
}

// A dormant node of the live release that never ran is listed: it has its
// type, its declared timeout and no run stats.
func TestListNodes_ListsANodeThatNeverRan(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db, liveNode{table: "dormant", nodeType: "dbt-model", timeout: intPtr(900)})

	rows, total, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).
		ListNodes(context.Background(), "", "", model.OperationRun, false, 50, 0)

	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, rows, 1)
	n := rows[0]
	assert.Equal(t, "svc", n.ProjectName)
	assert.Equal(t, "an", n.SchemaName)
	assert.Equal(t, "dormant", n.TableName)
	assert.Equal(t, "dbt-model", n.NodeType)
	assert.True(t, n.Dormant)
	assert.Zero(t, n.RunCount)
	assert.Nil(t, n.LastRunAt, "a node that never ran has no last run")
	assert.Empty(t, n.LastStatus)
	assert.Equal(t, -1, n.SuccessRatePct)
	assert.Equal(t, -1, n.MedianDurationSec)
	assert.Equal(t, -1, n.P95DurationSec)
	assert.Zero(t, n.FlakyRatePct)
	assert.Equal(t, "run", n.Operation)
	require.NotNil(t, n.TimeoutSeconds)
	assert.Equal(t, 900, *n.TimeoutSeconds)
}

// A table no node builds and a dbt test are nodes of the live release that
// the node list never shows or counts, with or without a schedule.
func TestListNodes_LeavesOutUnknownExternalNodes(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db,
		liveNode{table: "orders", nodeType: "dbt-model", schedule: "daily"},
		liveNode{table: "raw_events", nodeType: "unknown-external"},
		liveNode{table: "raw_clicks", nodeType: "unknown-external", schedule: "daily"},
		liveNode{table: "not_null_orders_id", nodeType: "dbt-test", testCount: intPtr(1)},
	)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
	ctx := context.Background()

	for _, op := range []model.Operation{model.OperationRun, model.OperationTest, model.OperationBuild} {
		rows, total, err := repo.ListNodes(ctx, "", "", op, false, 50, 0)
		require.NoError(t, err)
		if op == model.OperationTest {
			assert.Zero(t, total, "orders has no data test")
			assert.Empty(t, rows)
			continue
		}
		assert.Equal(t, 1, total, "operation %s", op)
		assert.Equal(t, []string{"orders"}, tablesOf(rows), "operation %s", op)
	}
	rows, total, err := repo.ListNodes(ctx, "raw_events", "", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Zero(t, total, "a search for an unknown-external table finds no node")
	assert.Empty(t, rows)
	rows, total, err = repo.ListNodes(ctx, "", "", model.OperationRun, true, 50, 0)
	require.NoError(t, err)
	assert.Zero(t, total, "an unknown-external node with no schedule is not dormant")
	assert.Empty(t, rows)
}

// The dormant filter is model.IsDormant in SQL. The live release holds a
// scheduled model and one node of no schedule of every declared node type:
// the dormant filter lists exactly the types IsDormant calls dormant, the full
// list adds the scheduled model, and each row's dormant flag is IsDormant of
// its type and schedule. The dormant node that ran comes first, with its
// stats.
func TestListNodes_DormantOnly(t *testing.T) {
	db := newTestDB(t)
	nodes := []liveNode{{table: "scheduled", nodeType: "dbt-model", schedule: "daily"}}
	var wantDormant []string
	wantListed := []string{"scheduled"}
	for _, nt := range model.NodeTypes() {
		table := "n_" + strings.ReplaceAll(string(nt), "-", "_")
		nodes = append(nodes, liveNode{table: table, nodeType: string(nt), testCount: intPtr(1)})
		if model.IsDormant(nt, "") {
			wantDormant = append(wantDormant, table)
		}
		if nt.IsBuilt() {
			wantListed = append(wantListed, table)
		}
	}
	require.NotEmpty(t, wantDormant)
	scheduleOf := map[string]string{}
	for _, n := range nodes {
		scheduleOf[n.table] = n.schedule
	}
	tenant := nodeListTenant(t, db, nodes...)
	const ran = "n_dbt_snapshot"
	require.Contains(t, wantDormant, ran)
	nodeListTask(t, db, tenant, "scheduled", "run", run.TaskStatusSucceeded, 5)
	nodeListTask(t, db, tenant, ran, "run", run.TaskStatusFailed, 10)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
	ctx := context.Background()

	dormant, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, true, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, len(wantDormant), total)
	require.ElementsMatch(t, wantDormant, tablesOf(dormant))
	assert.Equal(t, ran, dormant[0].TableName, "the dormant node that ran comes first")
	assert.Equal(t, 1, dormant[0].RunCount)
	assert.Equal(t, "failed", dormant[0].LastStatus)
	for _, n := range dormant {
		assert.True(t, n.Dormant, n.TableName)
	}

	all, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, len(wantListed), total)
	require.ElementsMatch(t, wantListed, tablesOf(all))
	for _, n := range all {
		assert.Equal(t, model.IsDormant(model.NodeType(n.NodeType), scheduleOf[n.TableName]), n.Dormant,
			"%s: the dormant flag is model.IsDormant", n.TableName)
	}

	filtered, total, err := repo.ListNodes(ctx, "scheduled", "", model.OperationRun, true, 50, 0)
	require.NoError(t, err)
	assert.Zero(t, total, "the search and the dormant filter both apply")
	assert.Empty(t, filtered)
}

// Nodes that ran come first, newest last run first; the nodes that never ran
// follow in project, schema and table order, and paging keeps that order.
func TestListNodes_NeverRunNodesComeLast(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db,
		liveNode{table: "b_never", nodeType: "dbt-model"},
		liveNode{table: "a_never", nodeType: "dbt-model"},
		liveNode{table: "older", nodeType: "dbt-model", schedule: "daily"},
		liveNode{table: "newer", nodeType: "dbt-model", schedule: "daily"},
	)
	nodeListTask(t, db, tenant, "older", "run", run.TaskStatusSucceeded, 10)
	nodeListTask(t, db, tenant, "newer", "run", run.TaskStatusSucceeded, 5)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
	ctx := context.Background()

	rows, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	require.Equal(t, []string{"newer", "older", "a_never", "b_never"}, tablesOf(rows))
	require.NotNil(t, rows[0].LastRunAt)
	require.NotNil(t, rows[1].LastRunAt)
	assert.True(t, rows[0].LastRunAt.After(*rows[1].LastRunAt))
	assert.Nil(t, rows[2].LastRunAt)
	assert.Nil(t, rows[3].LastRunAt)

	first, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 3, 0)
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	assert.Equal(t, []string{"newer", "older", "a_never"}, tablesOf(first))
	second, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 3, 3)
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	assert.Equal(t, []string{"b_never"}, tablesOf(second))
}

// The test dimension lists only the nodes with a known, positive data-test
// count, a node whose tests never ran included; the run dimension lists every
// built node.
func TestListNodes_TestOperationListsOnlyNodesWithTests(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db,
		liveNode{table: "tested", nodeType: "dbt-model", schedule: "daily", testCount: intPtr(2)},
		liveNode{table: "untested_yet", nodeType: "dbt-model", schedule: "daily", testCount: intPtr(1)},
		liveNode{table: "no_tests", nodeType: "dbt-model", schedule: "daily", testCount: intPtr(0)},
		liveNode{table: "unknown_tests", nodeType: "dbt-model", schedule: "daily"},
	)
	nodeListTask(t, db, tenant, "tested", "test", run.TaskStatusFailed, 5)
	nodeListTask(t, db, tenant, "untested_yet", "run", run.TaskStatusSucceeded, 6)
	nodeListTask(t, db, tenant, "no_tests", "run", run.TaskStatusSucceeded, 7)
	nodeListTask(t, db, tenant, "unknown_tests", "run", run.TaskStatusSucceeded, 8)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
	ctx := context.Background()

	tests, total, err := repo.ListNodes(ctx, "", "", model.OperationTest, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	require.Equal(t, []string{"tested", "untested_yet"}, tablesOf(tests))
	assert.Equal(t, 1, tests[0].RunCount)
	assert.Equal(t, "failed", tests[0].LastStatus)
	assert.Equal(t, "test", tests[0].Operation)
	assert.Zero(t, tests[1].RunCount, "untested_yet's run task is not a test")
	assert.Nil(t, tests[1].LastRunAt)
	assert.Equal(t, "test", tests[1].Operation)

	runs, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 4, total)
	assert.Equal(t, []string{"untested_yet", "no_tests", "unknown_tests", "tested"}, tablesOf(runs))
}

// The total counts every node of the live release the filters match, the
// nodes that never ran included, whatever the page; another tenant's nodes
// count for that tenant only.
func TestListNodes_TotalCountCountsEveryLiveNode(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db,
		liveNode{table: "ran_1", nodeType: "dbt-model", schedule: "daily"},
		liveNode{table: "ran_2", nodeType: "dbt-model", schedule: "daily"},
		liveNode{table: "ran_3", nodeType: "dbt-seed", schedule: "seed"},
		liveNode{table: "never_1", nodeType: "dbt-model"},
		liveNode{table: "never_2", nodeType: "python-csv", schedule: "daily"},
	)
	for i, table := range []string{"ran_1", "ran_2", "ran_3"} {
		nodeListTask(t, db, tenant, table, "run", run.TaskStatusSucceeded, i+1)
	}
	other := nodeListTenant(t, db, liveNode{table: "ran_1", nodeType: "dbt-model", schedule: "daily"})
	nodeListTask(t, db, other, "ran_1", "run", run.TaskStatusSucceeded, 1)
	repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
	ctx := context.Background()

	page, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 2, 0)
	require.NoError(t, err)
	assert.Equal(t, 5, total)
	assert.Equal(t, []string{"ran_1", "ran_2"}, tablesOf(page))

	past, total, err := repo.ListNodes(ctx, "", "", model.OperationRun, false, 2, 10)
	require.NoError(t, err)
	assert.Empty(t, past)
	assert.Equal(t, 5, total, "an empty page still carries the total")

	one, total, err := repo.ListNodes(ctx, "RAN_2", "svc", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, total, "the search is a case-insensitive exact match on the table name")
	assert.Equal(t, []string{"ran_2"}, tablesOf(one))

	others, total, err := postgres.NewNodeRunRepository(db, other, discardLogger()).
		ListNodes(ctx, "", "", model.OperationRun, false, 50, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, others, 1)
	assert.Equal(t, 1, others[0].RunCount, "another tenant's run of the same table is that tenant's only")
}

// A tenant with no live release has no node to list, whatever tasks it has.
func TestListNodes_ATenantWithNoLiveReleaseListsNothing(t *testing.T) {
	db := newTestDB(t)
	tenant := "nodes-" + uuid.NewString()[:8]
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM runs WHERE tenant_id = $1`, tenant) })
	nodeListTask(t, db, tenant, "orders", "run", run.TaskStatusSucceeded, 1)

	rows, total, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).
		ListNodes(context.Background(), "", "", model.OperationRun, false, 50, 0)

	require.NoError(t, err)
	assert.Zero(t, total)
	assert.Empty(t, rows)
}

// lastRunsOf lists tenant's nodes of operation, all of them when search is
// empty and the nodes of table search otherwise, and returns each listed
// node's row by table.
func lastRunsOf(t *testing.T, db *sqlx.DB, tenant, search string, operation model.Operation) map[string]*projection.NodeSummary {
	t.Helper()
	rows, _, err := postgres.NewNodeRunRepository(db, tenant, discardLogger()).
		ListNodes(context.Background(), search, "", operation, false, 50, 0)
	require.NoError(t, err)
	byTable := map[string]*projection.NodeSummary{}
	for _, r := range rows {
		byTable[r.TableName] = r
	}
	return byTable
}

// A node's last run is the creation of the run of its newest task of the
// listed operation, the same whether the list is searched or not: a newer
// task of another operation does not move it, and the run dimension counts a
// node's full refreshes as its runs.
func TestListNodes_ASearchReadsTheSameLastRun(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db,
		liveNode{table: "mixed", nodeType: "dbt-model", schedule: "daily", testCount: intPtr(1)},
		liveNode{table: "refreshed", nodeType: "dbt-model", schedule: "daily"},
	)
	ranAt := nodeListTask(t, db, tenant, "mixed", "run", run.TaskStatusSucceeded, 10)
	testedAt := nodeListTask(t, db, tenant, "mixed", "test", run.TaskStatusFailed, 5)
	nodeListTask(t, db, tenant, "refreshed", "full_refresh", run.TaskStatusSucceeded, 20)
	refreshedAt := nodeListTask(t, db, tenant, "refreshed", "full_refresh", run.TaskStatusFailed, 15)

	for _, c := range []struct {
		name, table string
		operation   model.Operation
		want        time.Time
		status      string
		runCount    int
	}{
		{"a newer test does not move the last run", "mixed", model.OperationRun, ranAt, "succeeded", 1},
		{"a newer test is the last test", "mixed", model.OperationTest, testedAt, "failed", 1},
		{"full refreshes are the runs of a node that only had them", "refreshed", model.OperationRun, refreshedAt, "failed", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			searched := lastRunsOf(t, db, tenant, c.table, c.operation)[c.table]
			listed := lastRunsOf(t, db, tenant, "", c.operation)[c.table]
			for read, n := range map[string]*projection.NodeSummary{"searched": searched, "listed": listed} {
				require.NotNil(t, n, "the %s list holds %s", read, c.table)
				require.NotNil(t, n.LastRunAt, "the %s list's last run of %s", read, c.table)
				assert.True(t, c.want.Equal(*n.LastRunAt), "the %s list's last run of %s is %v, want %v", read, c.table, *n.LastRunAt, c.want)
				assert.Equal(t, c.status, n.LastStatus, "the %s list", read)
				assert.Equal(t, c.runCount, n.RunCount, "the %s list", read)
			}
		})
	}
}

// The stats window holds a node's newest 50 tasks of the operation: a node
// with more counts 50, and its last run is the newest task's run, searched or
// not.
func TestListNodes_StatsCoverTheNewestFiftyTasks(t *testing.T) {
	db := newTestDB(t)
	tenant := nodeListTenant(t, db, liveNode{table: "busy", nodeType: "dbt-model", schedule: "daily"})
	var newest time.Time
	for age := 55; age >= 1; age-- {
		status := run.TaskStatusSucceeded
		if age > 50 {
			status = run.TaskStatusFailed // outside the window: no failure counts
		}
		newest = nodeListTask(t, db, tenant, "busy", "run", status, age)
	}

	for _, search := range []string{"", "busy"} {
		n := lastRunsOf(t, db, tenant, search, model.OperationRun)["busy"]
		require.NotNil(t, n, "search %q", search)
		assert.Equal(t, 50, n.RunCount, "search %q", search)
		assert.Equal(t, 100, n.SuccessRatePct, "the five older failures fall outside the window (search %q)", search)
		require.NotNil(t, n.LastRunAt, "search %q", search)
		assert.True(t, newest.Equal(*n.LastRunAt), "search %q: last run %v, want %v", search, *n.LastRunAt, newest)
	}
}
