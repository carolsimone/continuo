//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dueAfter reads how far after from an attempt's next check is; nil when it
// has none.
func dueAfter(t *testing.T, tx *sqlx.Tx, taskID any, attempt int, from time.Time) *time.Duration {
	t.Helper()
	var secs *float64
	require.NoError(t, tx.Get(&secs, `
		SELECT EXTRACT(EPOCH FROM next_check_at - $3::timestamptz)::float8 FROM task_attempts WHERE task_id = $1 AND attempt = $2`,
		taskID, attempt, from))
	if secs == nil {
		return nil
	}
	d := time.Duration(*secs * float64(time.Second))
	return &d
}

// The attempts run-controller dispatches are written in one statement, dispatched
// at the dispatch time each carries, and each due for its first check its
// window after the time of the dispatch.
func TestTaskAttempts_AddAttemptsWritesDispatchedAttemptsDueAfterTheirDispatch(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 2)
	stamped := time.Date(2026, 10, 22, 9, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		require.NoError(t, tasks.AddAttempts(ctx, []run.Attempt{
			{TaskID: ids[0], Number: 0, JobName: "job-a", Status: run.AttemptDispatched, DispatchedAt: &stamped, NextCheckIn: 5 * time.Minute},
			{TaskID: ids[1], Number: 1, JobName: "job-b-r1", Status: run.AttemptDispatched, DispatchedAt: &stamped, NextCheckIn: 5 * time.Minute},
		}))

		assert.Equal(t, map[string]string{ids[0].String() + "/0": "dispatched", ids[1].String() + "/1": "dispatched"},
			attemptStatuses(t, tx, ids...))
		for i, id := range ids {
			due := dueAfter(t, tx, id, i, stamped)
			require.NotNil(t, due)
			assert.Equal(t, 5*time.Minute, *due, "attempt %d is due 5 minutes after its dispatch", i)
			a, _, err := tasks.LoadAttempt(ctx, id, int32(i)) //nolint:gosec // G115: test fixture; 0 or 1.
			require.NoError(t, err)
			assert.True(t, stamped.Equal(*a.DispatchedAt), "attempt %d keeps its dispatch time", i)
		}
	})
}

// A save moves the next check to the attempt's own window after the save's
// time, keeps it when the attempt names none, and clears it once final.
func TestTaskAttempts_SaveSetsTheNextCheckAfterTheSave(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 1)
	dispatched := time.Date(2026, 10, 22, 9, 0, 0, 0, time.UTC)
	running := dispatched.Add(time.Minute)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		a := run.Attempt{TaskID: ids[0], JobName: "job-a", Status: run.AttemptDispatched, DispatchedAt: &dispatched, NextCheckIn: 5 * time.Minute}
		require.NoError(t, tasks.AddAttempts(ctx, []run.Attempt{a}))

		a.Status, a.NextCheckIn = run.AttemptRunning, 30*time.Minute
		require.NoError(t, tasks.SaveAttempt(ctx, a, running))
		require.NotNil(t, dueAfter(t, tx, ids[0], 0, running))
		assert.Equal(t, 30*time.Minute, *dueAfter(t, tx, ids[0], 0, running))

		a.NextCheckIn = 0
		require.NoError(t, tasks.SaveAttempt(ctx, a, running.Add(time.Minute)))
		assert.Equal(t, 30*time.Minute, *dueAfter(t, tx, ids[0], 0, running), "no window keeps the stored next check")

		a.Status, a.NextCheckIn = run.AttemptFailed, 0
		require.NoError(t, tasks.SaveAttempt(ctx, a, running.Add(2*time.Minute)))
		assert.Nil(t, dueAfter(t, tx, ids[0], 0, running), "a final attempt has no next check")
	})
}

// An attempt that is final has no next check, whichever way it is saved: over
// an open one that had a check, as a new row, and with or without a window.
func TestTaskAttempts_AFinalAttemptHasNoNextCheck(t *testing.T) {
	db := newTestDB(t)
	_, ids := newRunWithTasks(t, db, 3)
	at := time.Date(2026, 10, 22, 9, 0, 0, 0, time.UTC)

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		open := run.Attempt{TaskID: ids[0], JobName: "job-a", Status: run.AttemptRunning, DispatchedAt: &at, NextCheckIn: 5 * time.Minute}
		require.NoError(t, tasks.SaveAttempt(ctx, open, at))
		require.NotNil(t, dueAfter(t, tx, ids[0], 0, at), "the open attempt is due")
		open.Status, open.NextCheckIn = run.AttemptSucceeded, 0
		require.NoError(t, tasks.SaveAttempt(ctx, open, at))
		assert.Nil(t, dueAfter(t, tx, ids[0], 0, at), "ending an open attempt without a window clears its check")

		open = run.Attempt{TaskID: ids[1], JobName: "job-b", Status: run.AttemptRunning, DispatchedAt: &at, NextCheckIn: 5 * time.Minute}
		require.NoError(t, tasks.SaveAttempt(ctx, open, at))
		open.Status, open.NextCheckIn = run.AttemptFailed, 10*time.Minute
		require.NoError(t, tasks.SaveAttempt(ctx, open, at))
		assert.Nil(t, dueAfter(t, tx, ids[1], 0, at), "a window on an ending attempt is ignored")

		for _, status := range []run.AttemptStatus{run.AttemptSucceeded, run.AttemptFailed, run.AttemptStopped} {
			for n, in := range []time.Duration{0, 10 * time.Minute} {
				fresh := run.Attempt{TaskID: ids[2], Number: int32(n), JobName: "job-c", Status: status, DispatchedAt: &at, NextCheckIn: in}
				require.NoError(t, tasks.SaveAttempt(ctx, fresh, at))
				assert.Nil(t, dueAfter(t, tx, ids[2], n, at), "a new %s attempt saved with a window of %s has no check", status, in)
				_, err := tx.Exec(`DELETE FROM task_attempts WHERE task_id = $1 AND attempt = $2`, ids[2], n)
				require.NoError(t, err)
			}
		}
	})
}

// A stalled run's pending tasks are skipped; its other tasks keep their status.
func TestTaskCollection_SkipPendingSkipsOnlyTheRunsPendingTasks(t *testing.T) {
	db := newTestDB(t)
	storeFailureSchedule(t, db)
	tenant := pkgevents.DefaultTenantID
	runID, _ := insertTasks(t, db, tenant, map[string]run.TaskStatus{
		"ftable_a": run.TaskStatusSucceeded, "ftable_c": run.TaskStatusPending, "ftable_d": run.TaskStatusPending,
	})
	otherRun, _ := insertTasks(t, db, tenant, map[string]run.TaskStatus{"ftable_c": run.TaskStatusPending})

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		n, err := tasks.SkipPending(ctx, runID)
		require.NoError(t, err)
		assert.Equal(t, 2, n)
		var skipped, untouched int
		require.NoError(t, tx.Get(&skipped, `SELECT count(*) FROM tasks WHERE run_id = $1 AND status = 'skipped'`, runID))
		require.NoError(t, tx.Get(&untouched, `SELECT count(*) FROM tasks WHERE run_id = $1 AND status = 'pending'`, otherRun))
		assert.Equal(t, 2, skipped)
		assert.Equal(t, 1, untouched)
	})
}

// A run has an attempt in flight while a task of it is dispatched, queued,
// running or stopping.
func TestTaskCollection_HasInFlight(t *testing.T) {
	db := newTestDB(t)
	storeFailureSchedule(t, db)
	tenant := pkgevents.DefaultTenantID
	for status, want := range map[run.TaskStatus]bool{
		run.TaskStatusDispatched: true, run.TaskStatusQueued: true, run.TaskStatusRunning: true,
		run.TaskStatusStopping: true,
		run.TaskStatusPending:  false, run.TaskStatusSucceeded: false, run.TaskStatusFailed: false,
		run.TaskStatusCancelled: false, run.TaskStatusSkipped: false,
	} {
		runID, _ := insertTasks(t, db, tenant, map[string]run.TaskStatus{"ftable_a": run.TaskStatusSucceeded, "ftable_c": status})
		attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
			got, err := tasks.HasInFlight(ctx, runID)
			require.NoError(t, err)
			assert.Equal(t, want, got, "a task %s", status)
		})
	}
}

// A cancel stops a run's tasks that wait for or run an attempt: a pending task
// is cancelled, a dispatched, queued or running one with an open current
// attempt stopping, and one with no open current attempt (no attempt row, or
// an ended one) cancelled; an ended task and a task of another run are left
// as they are.
func TestTaskCollection_BeginStopCancelsPendingTasksAndStopsTasksInFlight(t *testing.T) {
	db := newTestDB(t)
	storeFailureSchedule(t, db)
	tenant := pkgevents.DefaultTenantID
	runID, ids := insertTasks(t, db, tenant, map[string]run.TaskStatus{
		"ftable_a": run.TaskStatusDispatched, "ftable_b": run.TaskStatusQueued, "ftable_c": run.TaskStatusPending,
		"ftable_d": run.TaskStatusSucceeded, "ftable_e": run.TaskStatusRunning,
		"ftable_f": run.TaskStatusRunning, "ftable_g": run.TaskStatusQueued,
	})
	_, others := insertTasks(t, db, tenant, map[string]run.TaskStatus{"ftable_a": run.TaskStatusRunning})
	require.NoError(t, insertAttempt(db, ids["ftable_a"], 0, "dispatched"))
	require.NoError(t, insertAttempt(db, ids["ftable_b"], 0, "queued"))
	require.NoError(t, insertAttempt(db, ids["ftable_e"], 0, "running"))
	require.NoError(t, insertAttempt(db, ids["ftable_g"], 0, "succeeded"))
	require.NoError(t, insertAttempt(db, others["ftable_a"], 0, "running"))

	attemptTx(t, db, func(ctx context.Context, tx *sqlx.Tx, tasks run.TaskCollection) {
		counts, err := tasks.BeginStop(ctx, runID, "user", time.Now())
		require.NoError(t, err)
		assert.Equal(t, run.StopCounts{Cancelled: 3, Stopping: 3}, counts)
		for table, want := range map[string]run.TaskStatus{
			"ftable_a": run.TaskStatusStopping, "ftable_b": run.TaskStatusStopping, "ftable_c": run.TaskStatusCancelled,
			"ftable_d": run.TaskStatusSucceeded, "ftable_e": run.TaskStatusStopping,
			"ftable_f": run.TaskStatusCancelled, "ftable_g": run.TaskStatusCancelled,
		} {
			var got run.TaskStatus
			require.NoError(t, tx.Get(&got, `SELECT status FROM tasks WHERE task_id = $1`, ids[table]))
			assert.Equal(t, want, got, table)
		}
		var other run.TaskStatus
		require.NoError(t, tx.Get(&other, `SELECT status FROM tasks WHERE task_id = $1`, others["ftable_a"]))
		assert.Equal(t, run.TaskStatusRunning, other, "another run's task")

		counts, err = tasks.BeginStop(ctx, runID, "user", time.Now())
		require.NoError(t, err)
		assert.Zero(t, counts, "a second stop finds nothing left to stop")

		targets, err := tasks.RequestStops(ctx, runID, time.Now())
		require.NoError(t, err)
		assert.Len(t, targets, 3, "every stopping task has an attempt asked to stop")
	})
}

// A retry is dispatched from the node its run's release holds.
func TestTaskGraph_NodeReadsOneNodeOfTheRelease(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	tenant := storeFailureSchedule(t, db)

	inGraphTx(t, db, tenant, func(g *postgres.TaskGraph) {
		n, found, err := g.Node(ctx, "rel-1", "e2e_schema.ftable_e")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, topology.Node{
			Key: "e2e_schema.ftable_e", UniqueID: "e2e_schema.ftable_e", ProjectName: "service-1", SchemaName: "e2e_schema",
			TableName: "ftable_e", NodeType: "dbt-model", ContentHash: "h-ftable_e", ImageTag: "service-1:5",
			ScheduleName: "e2e-schedule-failure",
		}, n)
		_, found, err = g.Node(ctx, "rel-1", "e2e_schema.nope")
		require.NoError(t, err)
		assert.False(t, found)
	})
}

// A retry, and a task a success makes ready, run the image the node's release
// named by digest: both reads carry the node's image digest.
func TestTaskGraph_NodeReadsCarryTheNodesImageDigest(t *testing.T) {
	const digest = "sha256:0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b0d2b"
	ctx := context.Background()
	db := newTestDB(t)
	tenant := storeFailureSchedule(t, db)
	_, err := db.Exec(`UPDATE topology_nodes SET image_digest = $2 WHERE tenant_id = $1 AND node_key = 'e2e_schema.ftable_g'`, tenant, digest)
	require.NoError(t, err)
	r := startScheduleRun(t, db, tenant, "e2e-schedule-failure", model.OperationRun)
	setTaskStatus(t, db, r, "e2e_schema.ftable_a", run.TaskStatusSucceeded)

	inGraphTx(t, db, tenant, func(g *postgres.TaskGraph) {
		n, found, err := g.Node(ctx, "rel-1", "e2e_schema.ftable_g")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, digest, n.ImageDigest)

		got, err := g.ReadyCandidates(ctx, r.RunID(), "rel-1", "e2e_schema.ftable_a")
		require.NoError(t, err)
		digests := map[topology.NodeKey]string{}
		for _, c := range got {
			digests[c.Node.Key] = c.Node.ImageDigest
		}
		assert.Equal(t, map[topology.NodeKey]string{"e2e_schema.ftable_c": "", "e2e_schema.ftable_g": digest}, digests)
	})
}

// A task a success makes ready is dispatched with its node's declared timeout.
func TestTaskGraph_ReadyCandidatesCarryTheNodesTimeout(t *testing.T) {
	ctx := context.Background()
	db := newTestDB(t)
	tenant := storeFailureSchedule(t, db)
	_, err := db.Exec(`UPDATE topology_nodes SET timeout_seconds = 7200 WHERE tenant_id = $1 AND node_key = 'e2e_schema.ftable_g'`, tenant)
	require.NoError(t, err)
	r := startScheduleRun(t, db, tenant, "e2e-schedule-failure", model.OperationRun)
	setTaskStatus(t, db, r, "e2e_schema.ftable_a", run.TaskStatusSucceeded)

	inGraphTx(t, db, tenant, func(g *postgres.TaskGraph) {
		got, err := g.ReadyCandidates(ctx, r.RunID(), "rel-1", "e2e_schema.ftable_a")
		require.NoError(t, err)
		require.Len(t, got, 2)
		assert.Equal(t, topology.NodeKey("e2e_schema.ftable_g"), got[1].Node.Key)
		require.NotNil(t, got[1].Node.TimeoutSeconds)
		assert.Equal(t, 7200, *got[1].Node.TimeoutSeconds)
		assert.Nil(t, got[0].Node.TimeoutSeconds, "a node that declares none carries none")
	})
}

// A retry, and a task a success makes ready, ask for the memory and the CPU
// their node asks for: both reads carry them.
func TestTaskGraph_NodeReadsCarryTheSizeTheNodeAsksFor(t *testing.T) {
	asked := model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 2500}
	ctx := context.Background()
	db := newTestDB(t)
	tenant := storeFailureSchedule(t, db)
	_, err := db.Exec(`UPDATE topology_nodes SET memory_bytes = 8589934592, cpu_millicores = 2500 WHERE tenant_id = $1 AND node_key = 'e2e_schema.ftable_g'`, tenant)
	require.NoError(t, err)
	r := startScheduleRun(t, db, tenant, "e2e-schedule-failure", model.OperationRun)
	setTaskStatus(t, db, r, "e2e_schema.ftable_a", run.TaskStatusSucceeded)

	inGraphTx(t, db, tenant, func(g *postgres.TaskGraph) {
		n, found, err := g.Node(ctx, "rel-1", "e2e_schema.ftable_g")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, asked, n.Asked)

		got, err := g.ReadyCandidates(ctx, r.RunID(), "rel-1", "e2e_schema.ftable_a")
		require.NoError(t, err)
		sizes := map[topology.NodeKey]model.JobAmounts{}
		for _, c := range got {
			sizes[c.Node.Key] = c.Node.Asked
		}
		assert.Equal(t, map[topology.NodeKey]model.JobAmounts{"e2e_schema.ftable_c": {}, "e2e_schema.ftable_g": asked}, sizes)
	})
}
