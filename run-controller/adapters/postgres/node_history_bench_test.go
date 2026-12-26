//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

// nodeHistoryPage is how many tasks the node page reads at once.
const nodeHistoryPage = 50

// BenchmarkListNodeTasks measures one node's newest nodeHistoryPage tasks, as
// the node page reads them when it opens and every five seconds while one of
// them goes on: of a node with 500 tasks and of one with 5,000, about seven
// months of an hourly schedule. The node is one of 20 with as many tasks each,
// and one task in twenty needed a second attempt. "newest-page" is the read of the
// database, and "history" that read with what is worked out from it: the stages of
// each attempt and the medians of the node.
//
//	go test -tags integration -run '^$' -bench BenchmarkListNodeTasks -benchtime 100x -count 10 -benchmem ./adapters/postgres/
func BenchmarkListNodeTasks(b *testing.B) {
	ctx := context.Background()
	db := newTestDB(b)
	for _, shape := range []nodeListShape{
		{name: "500-tasks", nodes: nodeListSchedules, runsPerNode: 500},
		{name: "5000-tasks", nodes: nodeListSchedules, runsPerNode: 5000},
	} {
		b.Run(shape.name, func(b *testing.B) {
			tenant := storeNodeListShape(b, db, shape)
			storeAttemptTelemetry(b, db, tenant)
			repo := postgres.NewNodeRunRepository(db, tenant, discardLogger())
			b.Run("newest-page", func(b *testing.B) {
				for range b.N {
					rows, err := repo.List(ctx, "svc_3", "analytics", "t_3", model.OperationRun, nodeHistoryPage)
					require.NoError(b, err)
					require.Len(b, rows, nodeHistoryPage)
				}
			})
			nodes := runreads.NewNodes(
				postgres.NewNodeReadRepository(func(string) postgres.NodeRunRepository { return repo }),
				postgres.NewViewOutageRepository(db, nil), 24*time.Hour, ports.SystemClock{},
			)
			b.Run("history", func(b *testing.B) {
				for range b.N {
					_, err := nodes.ListNodeTasks(ctx, tenant, "svc_3", "analytics", "t_3", model.OperationRun, nodeHistoryPage)
					require.NoError(b, err)
				}
			})
		})
	}
}

// storeAttemptTelemetry stores what every attempt of tenant keeps of its node
// telemetry but its query list, as an attempt that ran keeps it, and analyzes the
// table.
func storeAttemptTelemetry(b *testing.B, db *sqlx.DB, tenant string) {
	b.Helper()
	ctx := context.Background()
	_, err := db.ExecContext(ctx, `
		INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at, job_created_at, pod_has_machine_at, pod_name, machine_name,
		                               main_container_started_at, code_started_at, runtime_exited_at, cpu_time_seconds, memory_peak_bytes,
		                               runtime_start_seconds, warehouse_time_seconds, runtime_work_seconds, query_totals)
		SELECT tenant_id, task_id, attempt, CASE WHEN attempt = 0 THEN dispatched_at END,
		       dispatched_at + interval '300 milliseconds', dispatched_at + interval '700 milliseconds',
		       job_name || '-x7k2p', 'machine-' || (hashtext(task_id::text) & 7),
		       started_at, started_at + interval '2 seconds', finished_at, 6.4, 419430400, 1.8, 2.4, 0.8,
		       '[{"kind":"SELECT","count":8,"time_seconds":1.9,"rows":40},{"kind":"INSERT","count":1,"time_seconds":0.5,"rows":1200}]'
		FROM task_attempts WHERE tenant_id = $1`, tenant)
	require.NoError(b, err)
	_, err = db.ExecContext(ctx, `VACUUM ANALYZE attempt_telemetry`)
	require.NoError(b, err)
}
