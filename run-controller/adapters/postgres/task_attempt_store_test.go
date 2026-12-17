//go:build integration

package postgres_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// attemptTx opens a transaction on db, hands fn the task collection bound to
// it, and rolls the transaction back: an attempt test leaves nothing behind
// but the task rows it created itself.
func attemptTx(t *testing.T, db *sqlx.DB, fn func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection)) {
	t.Helper()
	ctx := context.Background()
	tx, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback() //nolint:errcheck
	fn(ctx, tx, postgres.NewTaskCollection(db, discardLogger()).ForTenant("default").WithTx(tx))
}

// newRunWithTasks inserts one run and n tasks of it, and deletes the run (and
// through it the tasks and their attempts) when the test ends.
func newRunWithTasks(t *testing.T, db *sqlx.DB, n int) (uuid.UUID, []uuid.UUID) {
	t.Helper()
	scheduleID := uuid.New()
	_, err := db.Exec(`
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at)
		VALUES ('default', $1, $2, 'running', $3)`, scheduleID, "attempts-"+scheduleID.String(), time.Now())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM runs WHERE run_id = $1`, scheduleID)
	})
	ids := make([]uuid.UUID, 0, n)
	for i := range n {
		id := uuid.New()
		_, err = db.Exec(`
			INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries)
			VALUES ((SELECT tenant_id FROM runs WHERE run_id = $2), $1, $2, 'svc', 'sch', $3, 'job-0', 'running', 2)`, id, scheduleID, "tbl"+string(rune('a'+i)))
		require.NoError(t, err)
		ids = append(ids, id)
	}
	return scheduleID, ids
}

func ptr[T any](v T) *T { return &v }

// attemptStatuses maps "<task_id>/<attempt>" to the stored status of every
// attempt of the given tasks.
func attemptStatuses(t *testing.T, tx *sqlx.Tx, taskIDs ...uuid.UUID) map[string]string {
	t.Helper()
	var rows []struct {
		Key    string `db:"key"`
		Status string `db:"status"`
	}
	require.NoError(t, tx.Select(&rows,
		`SELECT task_id::text || '/' || attempt AS key, status FROM task_attempts WHERE task_id = ANY($1)`, pq.Array(taskIDs)))
	out := map[string]string{}
	for _, r := range rows {
		out[r.Key] = r.Status
	}
	return out
}

// Every field of an attempt survives a save and a load.
func TestTaskAttempts_SaveThenLoadRoundTripsEveryField(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)
	at := func(s int) *time.Time { return ptr(time.Date(2026, 10, 21, 9, 0, s, 123456000, time.UTC)) }
	want := run.Attempt{
		TaskID: ids[0], Number: 1, JobName: "job-orders-r1", Status: run.AttemptFailed,
		FailureClass: ptr("transient"), FailureReason: ptr("oom_killed"),
		DispatchedAt: at(1), QueuedAt: at(2), StartedAt: at(3), FinishedAt: at(4),
		ExecutionSeconds: ptr(12.345), ExitCode: ptr(int32(137)),
		ErrorMessage: ptr("container killed"), LogS3Key: ptr("logs/job-orders-r1.log"),
		RunResultsURI: ptr("results/job-orders-r1.json"), ParseCache: ptr("hit"), ParseCacheReason: ptr("same hash"),
	}

	attemptTx(t, db, func(ctx context.Context, _ *sqlx.Tx, tasks run.TaskCollection) {
		require.NoError(t, tasks.SaveAttempt(ctx, want, *at(5)))

		got, found, err := tasks.LoadAttempt(ctx, ids[0], 1)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, want.TaskID, got.TaskID)
		assert.Equal(t, want.Number, got.Number)
		assert.Equal(t, want.JobName, got.JobName)
		assert.Equal(t, want.Status, got.Status)
		assert.Equal(t, want.FailureClass, got.FailureClass)
		assert.Equal(t, want.FailureReason, got.FailureReason)
		for name, pair := range map[string][2]*time.Time{
			"dispatched_at": {want.DispatchedAt, got.DispatchedAt}, "queued_at": {want.QueuedAt, got.QueuedAt},
			"started_at": {want.StartedAt, got.StartedAt}, "finished_at": {want.FinishedAt, got.FinishedAt},
		} {
			require.NotNil(t, pair[1], name)
			assert.True(t, pair[0].Equal(*pair[1]), "%s: want %v, got %v", name, pair[0], pair[1])
		}
		assert.Equal(t, want.ExecutionSeconds, got.ExecutionSeconds)
		assert.Equal(t, want.ExitCode, got.ExitCode)
		assert.Equal(t, want.ErrorMessage, got.ErrorMessage)
		assert.Equal(t, want.LogS3Key, got.LogS3Key)
		assert.Equal(t, want.RunResultsURI, got.RunResultsURI)
		assert.Equal(t, want.ParseCache, got.ParseCache)
		assert.Equal(t, want.ParseCacheReason, got.ParseCacheReason)
	})
}

// The dependents check findings an attempt reported survive a save and a load,
// as JSON whose absent dependents read []; an attempt without findings stores
// NULL.
func TestAttemptRepository_StoresTheDependentsCheckFindings(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 2)
	findings := &seedreload.Findings{
		DropSemantics: "cascade", Completeness: "complete", Checked: true,
		Dependents: []seedreload.Dependent{{Schema: "stg", Name: "v", Kind: "view", Owner: "svc", Depth: 1, Allowed: true}},
		Drops:      []seedreload.Drop{{Schema: "stg", Name: "v", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeDropped}},
	}
	none := &seedreload.Findings{DropSemantics: "restrict", Completeness: "partial"}

	saved := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], Number: 0, JobName: "job-0", Status: run.AttemptSucceeded,
			DispatchedAt: &saved, DependentsCheck: findings}, saved))
		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], Number: 1, JobName: "job-1", Status: run.AttemptFailed,
			DispatchedAt: &saved, DependentsCheck: none}, saved))
		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[1], Number: 0, JobName: "job-0", Status: run.AttemptRunning,
			DispatchedAt: &saved}, saved))

		got, found, err := tasks.LoadAttempt(ctx, ids[0], 0)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, findings, got.DependentsCheck)

		var dependents string
		require.NoError(t, tx.Get(&dependents,
			`SELECT dependents_check_findings->>'dependents' FROM task_attempts WHERE task_id = $1 AND attempt = 1`, ids[0]))
		assert.Equal(t, "[]", dependents)

		got, found, err = tasks.LoadAttempt(ctx, ids[1], 0)
		require.NoError(t, err)
		require.True(t, found)
		assert.Nil(t, got.DependentsCheck)
		var stored *string
		require.NoError(t, tx.Get(&stored, `SELECT dependents_check_findings::text FROM task_attempts WHERE task_id = $1`, ids[1]))
		assert.Nil(t, stored)
	})
}

// A second save of the same (task, attempt) replaces the facts, keeps the
// first dispatch time and never moves last_report_at backwards; each save
// stamps last_report_at with its own time.
func TestTaskAttempts_SaveReplacesTheRowAndKeepsItsDispatchTime(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)
	first := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	later := time.Date(2026, 10, 21, 10, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{
			TaskID: ids[0], Number: 0, JobName: "job-a", Status: run.AttemptRunning,
			DispatchedAt: &first, ErrorMessage: ptr("first"), LogS3Key: ptr("logs/first"),
		}, first))
		var reported time.Time
		require.NoError(t, tx.Get(&reported, `SELECT last_report_at FROM task_attempts WHERE task_id = $1`, ids[0]))
		assert.True(t, first.Equal(reported), "last_report_at is the save's time: %v", reported)

		future := later.Add(time.Hour)
		_, err := tx.Exec(`UPDATE task_attempts SET last_report_at = $2 WHERE task_id = $1`, ids[0], future)
		require.NoError(t, err)

		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{
			TaskID: ids[0], Number: 0, JobName: "job-b", Status: run.AttemptFailed,
			DispatchedAt: &later, ErrorMessage: ptr("second"), ExitCode: ptr(int32(1)),
		}, later))

		got, found, err := tasks.LoadAttempt(ctx, ids[0], 0)
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, "job-b", got.JobName)
		assert.Equal(t, run.AttemptFailed, got.Status)
		assert.Equal(t, ptr("second"), got.ErrorMessage)
		assert.Equal(t, ptr(int32(1)), got.ExitCode)
		assert.Nil(t, got.LogS3Key, "a replace carries exactly the facts of the second save")
		require.NotNil(t, got.DispatchedAt)
		assert.True(t, first.Equal(*got.DispatchedAt), "dispatched_at stays at the first save: %v", got.DispatchedAt)

		require.NoError(t, tx.Get(&reported, `SELECT last_report_at FROM task_attempts WHERE task_id = $1`, ids[0]))
		assert.True(t, future.Equal(reported), "last_report_at never moves backwards: %v", reported)
	})
}

// A save that reaches a final status clears the next check; a save that does
// not leaves it alone.
func TestTaskAttempts_SaveClearsTheNextCheckOnlyOnceFinal(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)

	at := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], JobName: "job-a", Status: run.AttemptDispatched,
			DispatchedAt: &at}, at))
		_, err := tx.Exec(`UPDATE task_attempts SET next_check_at = $2 WHERE task_id = $1`, ids[0], at.Add(time.Minute))
		require.NoError(t, err)

		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], JobName: "job-a", Status: run.AttemptRunning,
			DispatchedAt: &at}, at))
		var due *time.Time
		require.NoError(t, tx.Get(&due, `SELECT next_check_at FROM task_attempts WHERE task_id = $1`, ids[0]))
		assert.NotNil(t, due, "a running attempt keeps its next check")

		require.NoError(t, tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], JobName: "job-a", Status: run.AttemptSucceeded,
			DispatchedAt: &at}, at))
		require.NoError(t, tx.Get(&due, `SELECT next_check_at FROM task_attempts WHERE task_id = $1`, ids[0]))
		assert.Nil(t, due, "a final attempt has no next check")
	})
}

// The database stamps no dispatch time: a new attempt saved without one is
// refused, whether saved alone or added at its dispatch.
func TestTaskAttempts_ANewAttemptWithoutADispatchTimeIsRefused(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)
	at := time.Date(2026, 10, 21, 9, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, _ *sqlx.Tx, tasks run.TaskCollection) {
		err := tasks.SaveAttempt(ctx, run.Attempt{TaskID: ids[0], Number: 0, JobName: "job-a", Status: run.AttemptDispatched}, at)
		assertNotNullViolation(t, err, "dispatched_at")
	})
	attemptTx(t, db, func(ctx context.Context, _ *sqlx.Tx, tasks run.TaskCollection) {
		err := tasks.AddAttempts(ctx, []run.Attempt{{TaskID: ids[0], Number: 0, JobName: "job-a", Status: run.AttemptDispatched}}, at)
		assertNotNullViolation(t, err, "dispatched_at")
	})
}

// An attempt that was never saved reads as absent, without an error.
func TestTaskAttempts_LoadOfAnAbsentAttemptReportsNone(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)

	attemptTx(t, db, func(ctx context.Context, _ *sqlx.Tx, tasks run.TaskCollection) {
		got, found, err := tasks.LoadAttempt(ctx, ids[0], 3)
		require.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, run.Attempt{}, got)
	})
}

// A cancel asks the current attempt of each stopping task of its run to stop,
// when that attempt is open: its stop is requested at the cancel's time, its
// re-send count restarts and its next check is five minutes after the cancel.
// The attempt keeps the status it last reported. An ended attempt, the attempt
// of a task that is not stopping and an attempt of another run are left as
// they are.
func TestTaskAttempts_RequestStopsAsksTheCurrentOpenAttemptOfEachStoppingTask(t *testing.T) {
	conn := newTestDB(t)
	runID, ids := newRunWithTasks(t, conn, 4)
	_, others := newRunWithTasks(t, conn, 1)
	_, err := conn.Exec(`UPDATE tasks SET status = 'stopping' WHERE task_id = ANY($1)`,
		pq.Array([]uuid.UUID{ids[0], ids[1], ids[3], others[0]}))
	require.NoError(t, err)
	_, err = conn.Exec(`UPDATE tasks SET attempt = 1 WHERE task_id = $1`, ids[0])
	require.NoError(t, err)

	dispatched := time.Date(2026, 10, 21, 8, 0, 0, 0, time.UTC)
	cancelled := dispatched.Add(2 * time.Hour)

	attemptTx(t, conn, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		for _, a := range []run.Attempt{
			{TaskID: ids[0], Number: 0, JobName: "j0", Status: run.AttemptFailed},
			{TaskID: ids[0], Number: 1, JobName: "j0-r1", Status: run.AttemptRunning},
			{TaskID: ids[1], Number: 0, JobName: "j1", Status: run.AttemptDispatched},
			{TaskID: ids[2], Number: 0, JobName: "j2", Status: run.AttemptRunning},
			{TaskID: ids[3], Number: 0, JobName: "j3", Status: run.AttemptSucceeded},
			{TaskID: others[0], Number: 0, JobName: "j4", Status: run.AttemptRunning},
		} {
			a.DispatchedAt = &dispatched
			require.NoError(t, tasks.SaveAttempt(ctx, a, dispatched))
		}
		all := []uuid.UUID{ids[0], ids[1], ids[2], ids[3], others[0]}
		_, err := tx.Exec(`UPDATE task_attempts SET next_check_at = $2, checks_sent = 3
			WHERE task_id = ANY($1) AND status NOT IN ('succeeded', 'failed', 'stopped')`, pq.Array(all), cancelled.Add(-time.Hour))
		require.NoError(t, err)

		targets, err := tasks.RequestStops(ctx, runID, cancelled)

		require.NoError(t, err)
		want := []run.StopTarget{
			{TaskID: ids[0], Attempt: 1, JobName: "j0-r1"},
			{TaskID: ids[1], Attempt: 0, JobName: "j1"},
		}
		slices.SortFunc(want, func(x, y run.StopTarget) int { return strings.Compare(x.TaskID.String(), y.TaskID.String()) })
		assert.Equal(t, want, targets)

		var rows []struct {
			Key       string     `db:"key"`
			Status    string     `db:"status"`
			Requested *time.Time `db:"stop_requested_at"`
			DueIn     *float64   `db:"due_in"`
			Checks    int        `db:"checks_sent"`
		}
		require.NoError(t, tx.Select(&rows, `
			SELECT task_id::text || '/' || attempt AS key, status, stop_requested_at,
			       EXTRACT(EPOCH FROM next_check_at - $2::timestamptz)::float8 AS due_in, checks_sent
			FROM task_attempts WHERE task_id = ANY($1)`, pq.Array(all), cancelled))
		require.Len(t, rows, 6)
		requested := map[string]bool{ids[0].String() + "/1": true, ids[1].String() + "/0": true}
		for _, r := range rows {
			if requested[r.Key] {
				require.NotNil(t, r.Requested, "%s is asked to stop", r.Key)
				assert.True(t, cancelled.Equal(*r.Requested), "%s is asked to stop at the cancel's time: %v", r.Key, r.Requested)
				require.NotNil(t, r.DueIn, r.Key)
				assert.InDelta(t, (5 * time.Minute).Seconds(), *r.DueIn, 0.001, "%s is next asked about five minutes after the cancel", r.Key)
				assert.Zero(t, r.Checks, "%s counts its re-sends from the stop", r.Key)
				continue
			}
			assert.Nil(t, r.Requested, "%s is not asked to stop", r.Key)
			if r.DueIn != nil {
				assert.Less(t, *r.DueIn, 0.0, "%s keeps its next check", r.Key)
				assert.Equal(t, 3, r.Checks, "%s keeps its question count", r.Key)
			}
		}
		statuses := attemptStatuses(t, tx, ids[0], ids[1])
		assert.Equal(t, "running", statuses[ids[0].String()+"/1"], "a stop is not a report")
		assert.Equal(t, "dispatched", statuses[ids[1].String()+"/0"])
	})
}

// The state an attempt report locks names the task: its job, node and first
// dispatch.
func TestTaskAttempts_LoadAttemptStateCarriesTheTasksIdentity(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)
	dispatched := time.Date(2026, 10, 21, 7, 30, 0, 0, time.UTC)
	_, err := db.Exec(`UPDATE tasks SET dispatched_at = $2, attempt = 1 WHERE task_id = $1`, ids[0], dispatched)
	require.NoError(t, err)

	attemptTx(t, db, func(ctx context.Context, _ *sqlx.Tx, tasks run.TaskCollection) {
		got, found, err := tasks.LoadAttemptState(ctx, ids[0])

		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, "job-0", got.JobName)
		assert.Equal(t, "svc", got.ProjectName)
		assert.Equal(t, "sch", got.SchemaName)
		assert.Equal(t, "tbla", got.TableName)
		require.NotNil(t, got.DispatchedAt)
		assert.True(t, dispatched.Equal(*got.DispatchedAt))
		assert.Equal(t, int32(1), got.Attempt)
		assert.Equal(t, int32(2), got.MaxRetries)
	})
}
