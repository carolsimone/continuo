//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
)

// deletedPerStatement is how many query lists one statement of the retention
// sweeper deletes at most.
const deletedPerStatement = 1000

// BenchmarkQueryLists measures the reads and the deletion of query lists beside
// the lists of 10,500 attempts and of ten times as many, each with 10 queries:
// "read" is one attempt's list with 10 queries and with 300, the most a report
// lists, and "delete" one statement of the retention sweeper, which deletes the
// 1,000 oldest lists. Those are stored again before each iteration, outside the
// timer.
//
//	go test -tags integration -run '^$' -bench BenchmarkQueryLists -benchtime 10x ./adapters/postgres/
func BenchmarkQueryLists(b *testing.B) {
	ctx := context.Background()
	db := newTestDB(b)
	for _, shape := range []nodeListShape{
		{name: "10500-lists", nodes: nodeListSchedules, runsPerNode: 500},
		{name: "105000-lists", nodes: nodeListSchedules, runsPerNode: 5000},
	} {
		b.Run(shape.name, func(b *testing.B) {
			tenant := storeNodeListShape(b, db, shape)
			storeAttemptTelemetry(b, db, tenant)
			now := time.Now()
			storeQueryLists(b, db, tenant, now, nil, 10)
			attempts := attemptsOf(b, db, tenant, deletedPerStatement+1)
			old, long := attempts[:deletedPerStatement], attempts[deletedPerStatement]
			_, err := db.ExecContext(ctx, `DELETE FROM attempt_queries WHERE tenant_id = $1 AND task_id = $2`, tenant, long)
			require.NoError(b, err)
			storeQueryLists(b, db, tenant, now, []uuid.UUID{long}, 300)
			lists := postgres.NewQueryListRepository(db, nil)

			for _, read := range []struct {
				task    uuid.UUID
				queries int
			}{{old[0], 10}, {long, 300}} {
				b.Run(fmt.Sprintf("read-%d-queries", read.queries), func(b *testing.B) {
					for range b.N {
						got, err := lists.GetAttemptQueries(ctx, tenant, read.task, 0)
						require.NoError(b, err)
						require.Len(b, got.Queries, read.queries)
					}
				})
			}
			b.Run("delete", func(b *testing.B) {
				_, err := db.ExecContext(ctx, `VACUUM ANALYZE attempt_queries, attempt_telemetry`)
				require.NoError(b, err)
				b.ResetTimer()
				for range b.N {
					b.StopTimer()
					storeQueryLists(b, db, tenant, now.AddDate(0, 0, -100), old, 10)
					b.StartTimer()
					deleted, err := lists.DeleteStoredBefore(ctx, now.AddDate(0, 0, -90), deletedPerStatement)
					require.NoError(b, err)
					require.EqualValues(b, deletedPerStatement, deleted)
				}
			})
		})
	}
}

// attemptsOf returns the tasks of n attempts 0 of tenant.
func attemptsOf(b *testing.B, db *sqlx.DB, tenant string, n int) []uuid.UUID {
	b.Helper()
	var tasks []uuid.UUID
	require.NoError(b, db.Select(&tasks,
		`SELECT task_id FROM attempt_telemetry WHERE tenant_id = $1 AND attempt = 0 ORDER BY task_id LIMIT $2`, tenant, n))
	require.Len(b, tasks, n)
	return tasks
}

// storeQueryLists gives the attempts 0 of tasks, or every attempt of tenant when
// tasks is nil, a query list of that many queries, stored at storedAt. A list an
// attempt has already stays, with its age changed.
func storeQueryLists(b *testing.B, db *sqlx.DB, tenant string, storedAt time.Time, tasks []uuid.UUID, queries int) {
	b.Helper()
	_, err := db.Exec(`
		WITH listed AS (
			UPDATE attempt_telemetry SET query_list_stored_at = $2, query_list_deleted = false
			WHERE tenant_id = $1 AND ($3::uuid[] IS NULL OR attempt = 0 AND task_id = ANY($3))
			RETURNING tenant_id, task_id, attempt
		)
		INSERT INTO attempt_queries (tenant_id, task_id, attempt, list_index, position, kind, table_name,
		                             sent_after_seconds, time_seconds, row_count, before_code_start, failed)
		SELECT tenant_id, task_id, attempt, i, i, 'SELECT', 'analytics.orders_by_customer', i * 0.1, 0.1, 1200, i < 4, false
		FROM listed, generate_series(1, $4::int) AS i
		ON CONFLICT DO NOTHING`, tenant, storedAt, pq.Array(tasks), queries)
	require.NoError(b, err)
}
