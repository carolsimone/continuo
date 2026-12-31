package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/events"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/attemptreconcile"
	"github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"
)

// The benchmarks below measure the run-planning hot paths on synthetic
// releases stored in the test database the run-controller migrations built:
//
//	go test -tags integration -run '^$' -bench 'PlanRun|StartRun|TaskSucceeded|ReportsOfOneAttempt|TaskFailedRetry|FinalFailure|ReconcileDue' -benchtime 20x ./adapters/postgres/

// The synthetic release shapes the benchmarks run on, besides cascade2000.
var (
	dag2000  = releaseShape{name: "dag-2000", nodes: 2000, levels: 20, fanIn: 2}
	chain500 = releaseShape{name: "chain-500", nodes: 500, levels: 500, fanIn: 1}
	test2000 = releaseShape{name: "test-2000", nodes: 2000, levels: 1, fanIn: 1, tests: true}
	// replaced2000 is 1,000 Python nodes that replace their rows, each read by one
	// view: a run of them rebuilds every view, and the success of a node opens the
	// outage of its view.
	replaced2000 = releaseShape{name: "replaced-2000", nodes: 2000, levels: 2, fanIn: 1, replaced: true}
)

// BenchmarkPlanRun measures what the planner of a schedule run reads and
// computes before the run is stored: lock the topology, read the live release,
// the schedule's graph and the views its tasks rebuild, and select the tasks.
func BenchmarkPlanRun(b *testing.B) {
	for _, shape := range []releaseShape{dag2000, chain500, replaced2000} {
		b.Run(shape.name, func(b *testing.B) {
			ctx := context.Background()
			db := newTestDB(b)
			tenant := storeShape(b, db, shape)
			u := postgres.NewPostgresUnitOfWork(db, ports.SystemClock{}, discardLogger(), nil)
			require.NoError(b, u.Begin(ctx))
			require.NoError(b, u.Topology().SetLivePointer(ctx, tenant, topology.Pointer{ReleaseID: "rel-1", PromotionSeq: 1}, time.Now()))
			require.NoError(b, u.Commit())
			planner := runstart.Planner{Family: warehouse.SchemaBound, Engine: "postgres"}
			b.ResetTimer()
			for range b.N {
				require.NoError(b, u.Begin(ctx))
				sel, err := planner.Schedule(ctx, u, tenant, shape.schedule(), model.OperationRun)
				require.NoError(b, err)
				require.NoError(b, u.Rollback())
				require.Len(b, sel.Plan.Tasks, shape.nodes)
			}
		})
	}
}

// BenchmarkStartRun measures a schedule run's creating transaction: read the
// schedule's graph, select its tasks, store the run row, start it (one COPY of
// every task and one INSERT of the first attempt of every ready task), save
// it, write one outbox row per ready task and commit.
func BenchmarkStartRun(b *testing.B) {
	for _, shape := range []releaseShape{dag2000, chain500, test2000, cascade2000, replaced2000} {
		b.Run(shape.name, func(b *testing.B) {
			db := newTestDB(b)
			tenant := storeShape(b, db, shape)
			op := model.OperationRun
			if shape.tests {
				op = model.OperationTest
			}
			b.ResetTimer()
			for range b.N {
				r := startScheduleRun(b, db, tenant, shape.schedule(), op)
				b.StopTimer()
				deleteRun(b, db, r.RunID())
				b.StartTimer()
			}
		})
	}
}

// BenchmarkTaskSucceeded measures the whole task.status.updated:v1
// transaction for a task's success, as AttemptReportHandler runs it: lock the
// run, the task and the attempt, apply the report, save the run, write its
// dispatches, commit. Tasks succeed in key order, which is level order; once
// every task has succeeded the run is restored to how it was created, outside
// the timer.
func BenchmarkTaskSucceeded(b *testing.B) {
	for _, shape := range []releaseShape{dag2000, chain500, replaced2000} {
		b.Run(shape.name, func(b *testing.B) {
			benchmarkReports(b, shape, func(keys []string, i int) (string, []run.AttemptReport) {
				return keys[i%len(keys)], []run.AttemptReport{{Status: run.AttemptSucceeded}}
			})
		})
	}
}

// BenchmarkReportsOfOneAttempt measures the same transaction for every report
// execution-controller writes of one attempt that succeeds, in the order it
// writes them: one transaction a report, one attempt an iteration. The
// consumer of task.status.updated:v1 applies one report at a time, so this is
// the time one attempt takes of it. The last report tells what the attempt's node
// telemetry adds up to: once with 10 queries, about as many as dbt sends to build
// a table, and once with the most a report lists.
func BenchmarkReportsOfOneAttempt(b *testing.B) {
	for _, queries := range []int{10, 300} {
		measured := measuredWith(queries)
		b.Run(fmt.Sprintf("%s/%d-queries", dag2000.name, queries), func(b *testing.B) {
			benchmarkReports(b, dag2000, func(keys []string, i int) (string, []run.AttemptReport) {
				return keys[i%len(keys)], reportsOfOneAttempt(measured)
			})
		})
	}
}

// reportsOfOneAttempt is every report execution-controller writes of an
// attempt that succeeds, in order: it took the dispatch, the Job was created,
// the pod got its machine, the main container started, the node's code started,
// the attempt succeeded. Each carries what the ones before it carried, and the
// last one measured.
func reportsOfOneAttempt(measured *model.NodeTelemetry) []run.AttemptReport {
	queuedAt := time.Now().Add(-time.Minute)
	createdAt, placedAt := queuedAt.Add(time.Second), queuedAt.Add(2*time.Second)
	startedAt, codeStartedAt, finishedAt := queuedAt.Add(10*time.Second), queuedAt.Add(15*time.Second), queuedAt.Add(time.Minute)
	pod, machine := "bench-attempt-x7k2m", "machine-1"

	queued := run.AttemptReport{Status: run.AttemptQueued, QueuedAt: &queuedAt}
	created := queued
	created.JobCreatedAt = &createdAt
	placed := created
	placed.PodHasMachineAt, placed.PodName, placed.MachineName = &placedAt, &pod, &machine
	running := placed
	running.Status, running.StartedAt = run.AttemptRunning, &startedAt
	coding := running
	coding.MainContainerStartedAt, coding.CodeStartedAt = &startedAt, &codeStartedAt
	succeeded := coding
	succeeded.Status, succeeded.FinishedAt, succeeded.RuntimeExitedAt = run.AttemptSucceeded, &finishedAt, &finishedAt
	succeeded.NodeTelemetry = measured
	return []run.AttemptReport{queued, created, placed, running, coding, succeeded}
}

// measuredWith is what the node telemetry of an attempt adds up to that sent that
// many queries, all of them in its query list: a third of them before the node's
// code started, and every other one with the table it names and its rows.
func measuredWith(queries int) *model.NodeTelemetry {
	cpu, start, warehouseTime, work := 6*time.Second, 5*time.Second, 40*time.Second, 5*time.Second
	peak, rows := int64(400<<20), int64(1200)
	kinds := []string{"SELECT", "CREATE", "INSERT", "ALTER"}
	out := &model.NodeTelemetry{CPUTime: &cpu, MemoryPeakBytes: &peak, RuntimeStart: &start, WarehouseTime: &warehouseTime, RuntimeWork: &work}
	for _, kind := range kinds {
		out.QueryTotals = append(out.QueryTotals, model.QueryTotals{Kind: kind, Count: int64(queries / len(kinds)), Time: 10 * time.Second, Rows: &rows})
	}
	each := warehouseTime / time.Duration(queries)
	for i := range queries {
		q := model.ListedQuery{Position: int64(i + 1), Kind: kinds[i%len(kinds)], SentAfter: time.Duration(i) * each, Time: each,
			BeforeCodeStart: i < queries/3}
		if i%2 == 0 {
			q.Table, q.Rows = "analytics.orders_by_customer", &rows
		}
		out.Queries = append(out.Queries, q)
	}
	return out
}

// BenchmarkTaskFailedRetry measures the same transaction for a retryable
// failure with budget left: it stores the failed attempt, adds the next one
// and writes its dispatch. The failures cycle through the tasks dag-2000
// dispatched at creation, its first level.
func BenchmarkTaskFailedRetry(b *testing.B) {
	roots := dag2000.nodes / dag2000.levels
	b.Run(dag2000.name, func(b *testing.B) {
		benchmarkReports(b, dag2000, func(keys []string, i int) (string, []run.AttemptReport) {
			return keys[i%roots], []run.AttemptReport{{Status: run.AttemptFailed, FailureReason: model.FailureReasonExitCode}}
		})
	})
}

// BenchmarkFinalFailure measures the same transaction for the cascade root
// failing in a way that is not retried: every other task of the run descends
// from it, so the transaction skips them all and finalizes the run.
func BenchmarkFinalFailure(b *testing.B) {
	b.Run(cascade2000.name, func(b *testing.B) {
		benchmarkReports(b, cascade2000, func([]string, int) (string, []run.AttemptReport) {
			return "bench.fail_root", []run.AttemptReport{{Status: run.AttemptFailed, FailureReason: model.FailureReasonDeadlineExceeded}}
		})
	})
}

// benchmarkReports starts a run of shape and times, per iteration, the
// reports next returns of attempt 0 of the task it names for iteration i, each
// in a transaction of its own. The run is restored to how it was created
// before an iteration that would repeat a task, outside the timer. The
// tables' statistics are taken once the run is stored, so the numbers do not
// change with the moment autoanalyze runs.
func benchmarkReports(b *testing.B, shape releaseShape, next func(keys []string, i int) (string, []run.AttemptReport)) {
	ctx := context.Background()
	db := newTestDB(b)
	tenant := storeShape(b, db, shape)
	r := startScheduleRun(b, db, tenant, shape.schedule(), model.OperationRun)
	var keys []string
	require.NoError(b, db.Select(&keys,
		`SELECT node_key FROM tasks WHERE run_id = $1 ORDER BY node_key COLLATE "C"`, r.RunID()))
	_, err := db.Exec(`ANALYZE runs, tasks, task_attempts, attempt_telemetry, attempt_queries`)
	require.NoError(b, err)
	handler := handlers.NewAttemptReportHandler(testTaskDefaults, noRunMetrics{}, noRunMetrics{}, warehouse.SchemaBound, discardLogger())
	u := newPlanningUoW(db)
	defer u.Rollback() // a report that failed left its transaction open, and deleting the run would wait for it
	reported := map[string]bool{}

	b.ResetTimer()
	for i := range b.N {
		key, reports := next(keys, i)
		if reported[key] {
			b.StopTimer()
			restoreRun(b, db, r.RunID())
			clear(reported)
			b.StartTimer()
		}
		reported[key] = true
		for _, rep := range reports {
			rep.TaskID = run.TaskIDFor(tenant, r.RunID(), topology.NodeKey(key))
			require.NoError(b, u.Begin(ctx))
			require.NoError(b, handler.Handle(ctx, u, events.AttemptReported{TenantID: tenant, RunID: r.RunID(), Report: rep}, uuid.Nil))
			require.NoError(b, u.Commit())
		}
	}
}

// BenchmarkReconcileDue measures one pass of the attempt reconcile with 2,000
// attempts in flight and every one of them due: it asks about the oldest
// DueLimit, each in a transaction of its own that locks the attempt, writes
// its dispatch and moves its next check. Before each pass every attempt is
// made due again, outside the timer.
func BenchmarkReconcileDue(b *testing.B) {
	ctx := context.Background()
	db := newTestDB(b)
	tenant := storeShape(b, db, dag2000)
	r := startScheduleRun(b, db, tenant, dag2000.schedule(), model.OperationRun)
	_, err := db.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at, next_check_at)
		SELECT tenant_id, task_id, 0, job_name, 'dispatched', $2::timestamptz, $2::timestamptz FROM tasks WHERE run_id = $1
		ON CONFLICT (tenant_id, task_id, attempt) DO NOTHING`, r.RunID(), time.Now())
	require.NoError(b, err)
	_, err = db.Exec(`UPDATE tasks SET status = 'dispatched', dispatched_at = coalesce(dispatched_at, now())
		WHERE run_id = $1`, r.RunID())
	require.NoError(b, err)
	// Without fresh statistics Postgres can believe the tables just filled are
	// empty and read the due attempts with a plan that never ends.
	_, err = db.Exec(`ANALYZE runs, tasks, task_attempts, attempt_telemetry`)
	require.NoError(b, err)
	loop := attemptreconcile.New(scopedUoW(db, tenant), testTaskDefaults, noRunMetrics{}, nil, discardLogger())

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		_, err := db.Exec(`
			UPDATE task_attempts a SET next_check_at = $2::timestamptz - interval '1 second'
			FROM tasks t WHERE a.task_id = t.task_id AND t.run_id = $1`, r.RunID(), time.Now())
		require.NoError(b, err)
		_, err = db.Exec(`DELETE FROM run_controller_outbox WHERE aggregate_id = $1`, r.RunID())
		require.NoError(b, err)
		b.StartTimer()
		require.NoError(b, loop.Pass(ctx))
		b.StopTimer()
		var asked int
		require.NoError(b, db.Get(&asked, `SELECT count(*) FROM run_controller_outbox WHERE aggregate_id = $1`, r.RunID()))
		require.Equalf(b, attemptreconcile.DueLimit, asked,
			"with %d attempts due, a pass must ask about exactly DueLimit (%d) of them, one dispatch each; it asked about %d",
			dag2000.nodes, attemptreconcile.DueLimit, asked)
	}
}

// noRunMetrics counts nothing: neither the run series nor the seed reload
// series.
type noRunMetrics struct{}

func (noRunMetrics) RunStalled()                    {}
func (noRunMetrics) RunsCancelling(_, _ int)        {}
func (noRunMetrics) RunCancelled(time.Duration)     {}
func (noRunMetrics) LeaseWaiters(int)               {}
func (noRunMetrics) LeaseGranted(time.Duration)     {}
func (noRunMetrics) LeaseRepaired()                 {}
func (noRunMetrics) CommandRequest(string, string)  {}
func (noRunMetrics) CronFire(string)                {}
func (noRunMetrics) CronFires(string, int)          {}
func (noRunMetrics) Schedules(int, int, int)        {}
func (noRunMetrics) SeedReloadEnded(string, string) {}
func (noRunMetrics) SeedReloadStopped(string)       {}
func (noRunMetrics) ViewRebuilt(time.Duration)      {}

// restoreRun returns a started run to how Start stored it: the tasks it
// dispatched at creation (their dispatched_at equals their created_at)
// dispatched at attempt 0 with only their attempt 0, dispatched, which keeps of
// its node telemetry only when its task was ready; every other task pending with
// no attempt; and the run running with no terminal task.
// The run's outbox rows are deleted; no relay publishes them here.
func restoreRun(tb testing.TB, db *sqlx.DB, runID uuid.UUID) {
	tb.Helper()
	_, err := db.Exec(`
		DELETE FROM task_attempts a USING tasks t
		WHERE a.task_id = t.task_id AND t.run_id = $1
		  AND (a.attempt > 0 OR t.dispatched_at IS DISTINCT FROM t.created_at)`, runID)
	require.NoError(tb, err)
	_, err = db.Exec(`
		UPDATE task_attempts a SET status = 'dispatched', finished_at = NULL, failure_class = NULL, failure_reason = NULL,
		       next_check_at = $2::timestamptz + interval '5 minutes', last_report_at = NULL
		FROM tasks t WHERE a.task_id = t.task_id AND t.run_id = $1`, runID, time.Now())
	require.NoError(tb, err)
	_, err = db.Exec(`
		WITH kept AS (
			DELETE FROM attempt_telemetry k USING tasks t WHERE k.task_id = t.task_id AND t.run_id = $1
			RETURNING k.tenant_id, k.task_id, k.attempt, k.task_ready_at
		)
		INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at) SELECT * FROM kept`, runID)
	require.NoError(tb, err)
	_, err = db.Exec(`
		UPDATE tasks
		SET status = CASE WHEN dispatched_at = created_at THEN 'dispatched' ELSE 'pending' END, attempt = 0,
		    dispatched_at = CASE WHEN dispatched_at = created_at THEN dispatched_at END
		WHERE run_id = $1`, runID)
	require.NoError(tb, err)
	_, err = db.Exec(`
		UPDATE runs SET status = 'running', terminal_task_count = 0, completed_at = NULL
		WHERE run_id = $1`, runID)
	require.NoError(tb, err)
	_, err = db.Exec(`DELETE FROM run_controller_outbox WHERE aggregate_id = $1`, runID)
	require.NoError(tb, err)
}

// deleteRun deletes a run with its tasks and outbox rows.
func deleteRun(tb testing.TB, db *sqlx.DB, runID uuid.UUID) {
	tb.Helper()
	_, err := db.Exec(`DELETE FROM run_controller_outbox WHERE aggregate_id = $1`, runID)
	require.NoError(tb, err)
	_, err = db.Exec(`DELETE FROM runs WHERE run_id = $1`, runID)
	require.NoError(tb, err)
}
