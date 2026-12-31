//go:build integration

package postgres_test

import (
	"context"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

const (
	timedRunSchedules       = 20
	timedRunsPerSchedule    = 60
	timedRunRetriedOneOutOf = 20
)

// BenchmarkSchedulePerformance measures the last 14 and the last 30 times a schedule got
// to its end, as the schedule page's Performance tab reads them: of a schedule of 50
// nodes and of one of 500, whose every run succeeded, and of one of 50 and one of 500
// nodes with failed runs and reruns between them. The schedule is one of
// timedRunSchedules as large, each of which cron fired timedRunsPerSchedule times. "read"
// is the read of the database, and "performance" that read with what is worked out from
// it: the split of each run and the medians of each node.
//
//	go test -tags integration -run '^$' -bench BenchmarkSchedulePerformance -benchtime 20x -count 10 -benchmem ./adapters/postgres/
func BenchmarkSchedulePerformance(b *testing.B) {
	ctx := context.Background()
	db := newTestDB(b)
	for _, shape := range []struct {
		name  string
		nodes int
		fail  bool
	}{{"50-nodes", 50, false}, {"500-nodes", 500, false}, {"50-nodes-with-failures", 50, true}, {"500-nodes-with-failures", 500, true}} {
		b.Run(shape.name, func(b *testing.B) {
			tenant := storeSchedulesThatRan(b, db, shape.nodes, shape.fail)
			repo := postgres.NewTimedRunReadRepository(db)
			for _, read := range []struct {
				name string
				runs int
			}{{"14-runs", 14}, {"30-runs", 30}} {
				b.Run(read.name+"/read", func(b *testing.B) {
					for range b.N {
						runs, err := repo.ListTimedRuns(ctx, tenant, "sched_3", read.runs)
						require.NoError(b, err)
						require.Len(b, runs, read.runs)
						require.Len(b, runs[0].Tasks, shape.nodes)
					}
				})
				times := runreads.NewScheduleTimes(repo, ports.SystemClock{})
				b.Run(read.name+"/performance", func(b *testing.B) {
					for range b.N {
						p, err := times.Performance(ctx, tenant, "sched_3", read.runs)
						require.NoError(b, err)
						require.Len(b, p.Nodes, shape.nodes)
					}
				})
			}
		})
	}
}

// storeSchedulesThatRan stores timedRunSchedules schedules of nodes dbt models each, which
// cron all fired timedRunsPerSchedule times, for a new tenant, and returns the tenant. The
// rows of one run lie together, as continuo stores a run's tasks in one transaction. One
// task in timedRunRetriedOneOutOf needed a second attempt. Every run succeeded, or, when
// fail is set, two cron runs in four failed at the node in the middle of the schedule: a
// rerun did the rest of the one, and nobody finished the other.
func storeSchedulesThatRan(b *testing.B, db *sqlx.DB, nodes int, fail bool) string {
	b.Helper()
	ctx := context.Background()
	tenant := planningTenant(b, db)
	b.Cleanup(func() {
		_, _ = db.ExecContext(context.Background(), `DELETE FROM runs WHERE tenant_id = $1`, tenant)
	})
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO topology_releases (tenant_id, release_id, promotion_seq, topology_uri, topology_sha256)
		  VALUES ($1, 'rel-1', 1, 's3://bench/topology.json.gz', 'bench')`, []any{tenant}},
		{`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name, table_name, node_type, schedule_name)
		  SELECT $1, 'rel-1', 'analytics.s' || s || '_t' || n, 'model.svc_' || (n % 10) || '.s' || s || '_t' || n, 'svc_' || (n % 10),
		         'analytics', 's' || s || '_t' || n, 'dbt-model', 'sched_' || s
		  FROM generate_series(0, $2::int - 1) AS s, generate_series(0, $3::int - 1) AS n`, []any{tenant, timedRunSchedules, nodes}},
		{`INSERT INTO runs (run_id, tenant_id, schedule_name, status, created_at, started_at, completed_at, kind, operation, release_id, promotion_seq)
		  SELECT gen_random_uuid(), $1, 'sched_' || s, CASE WHEN $4 AND k % 4 < 2 THEN 'failed' ELSE 'succeeded' END,
		         t.at, t.at + interval '1 second', t.at + interval '10 minutes', 'cron', 'run', 'rel-1', 1
		  FROM generate_series(0, $2::int - 1) AS s, generate_series(0, $3::int - 1) AS k,
		       LATERAL (SELECT now() - make_interval(hours => k, mins => s % 60) AS at) t
		  ORDER BY t.at`, []any{tenant, timedRunSchedules, timedRunsPerSchedule, fail}},
		{`INSERT INTO runs (run_id, tenant_id, schedule_name, status, created_at, started_at, completed_at, kind, source_run_id, operation, release_id, promotion_seq)
		  SELECT gen_random_uuid(), $1, f.schedule_name, 'succeeded', f.completed_at + interval '10 minutes', f.completed_at + interval '11 minutes',
		         f.completed_at + interval '20 minutes', 'rerun', f.run_id, 'run', 'rel-1', 1
		  FROM (SELECT *, row_number() OVER (PARTITION BY schedule_name ORDER BY created_at) AS nth FROM runs WHERE tenant_id = $1 AND status = 'failed') f
		  WHERE f.nth % 2 = 0
		  ORDER BY f.created_at`, []any{tenant}},
		{`INSERT INTO tasks (task_id, run_id, tenant_id, created_at, project_name, schema_name, table_name, job_name, status, attempt, max_retries,
		                    operation, node_key, dispatched_at)
		  SELECT gen_random_uuid(), r.run_id, $1, r.created_at, n.project_name, n.schema_name, n.table_name, 'job-' || left(md5(r.run_id || n.node_key), 20),
		         CASE WHEN r.status = 'succeeded' OR n.place < $3::int / 2 THEN 'succeeded' WHEN n.place = $3::int / 2 THEN 'failed' ELSE 'skipped' END,
		         CASE WHEN hashtext(r.run_id || n.node_key) % $2 = 0 THEN 1 ELSE 0 END, 2, 'run', n.node_key,
		         CASE WHEN CASE r.status WHEN 'failed' THEN n.place <= $3::int / 2 ELSE r.kind = 'cron' OR n.place >= $3::int / 2 END THEN r.created_at END
		  FROM runs r
		  JOIN (SELECT *, split_part(table_name, '_t', 2)::int AS place FROM topology_nodes) n
		    ON n.tenant_id = r.tenant_id AND n.release_id = r.release_id AND n.schedule_name = r.schedule_name
		  WHERE r.tenant_id = $1
		  ORDER BY r.created_at, r.run_id`, []any{tenant, timedRunRetriedOneOutOf, nodes}},
		{`INSERT INTO task_attempts (task_id, tenant_id, attempt, job_name, status, dispatched_at, started_at, finished_at, last_report_at)
		  SELECT t.task_id, t.tenant_id, a, t.job_name || '-' || a, CASE WHEN a < t.attempt THEN 'failed' ELSE t.status END,
		         d.at, d.at + interval '2 seconds', d.at + interval '7 seconds', d.at + interval '7300 milliseconds'
		  FROM tasks t, generate_series(0, 1) AS a, LATERAL (SELECT t.created_at + make_interval(mins => a) AS at) d
		  WHERE t.tenant_id = $1 AND t.dispatched_at IS NOT NULL AND a <= t.attempt
		  ORDER BY t.created_at, t.run_id`, []any{tenant}},
	} {
		_, err := db.ExecContext(ctx, stmt.sql, stmt.args...)
		require.NoError(b, err)
	}
	storeAttemptTelemetry(b, db, tenant)
	_, err := db.ExecContext(ctx, `VACUUM ANALYZE runs, tasks, task_attempts, topology_nodes`)
	require.NoError(b, err)
	return tenant
}
