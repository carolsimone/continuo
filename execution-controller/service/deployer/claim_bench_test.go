//go:build integration

package deployer_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// benchTenants are the tenants whose attempts fill the queue of
// BenchmarkDispatcher_ClaimsOneFromALongQueue, each with a registered worker.
var benchTenants = []string{"acme", "globex", "initech", "umbrella"}

// BenchmarkDispatcher_ClaimsOneFromALongQueue measures one claim and its
// launch while the Job capacity is full but for one place: the deployments
// table holds n due pending attempts of four tenants spread over 100 runs, and
// 49 running attempts under a Job capacity of 50, so each ProcessBatch ranks
// the whole queue, reserves one attempt and hands it to its tenant's worker.
// Outside the timer the handed attempt is deleted, with its Run intent, and a
// new due attempt takes its place in the queue. It runs at two sizes ten times
// apart, so a claim that ranks every due row shows as growth.
//
//	go test -tags integration -run '^$' -bench ClaimsOneFromALongQueue -count 10 -benchmem ./service/deployer/
func BenchmarkDispatcher_ClaimsOneFromALongQueue(b *testing.B) {
	for _, n := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("queued=%d", n), func(b *testing.B) {
			db, cleanup := setupPostgres(b)
			defer cleanup()
			for _, tenant := range benchTenants {
				registerWorkerOf(b, db, tenant)
			}
			payload := deployablePayload(b)
			insertBenchAttempts(b, db, payload, n, "pending")
			insertBenchAttempts(b, db, payload, 49, "running")
			if _, err := db.Exec(`ANALYZE deployments`); err != nil {
				b.Fatal(err)
			}
			disp := newTestDispatcher(db, 50)
			ctx := context.Background()
			b.ResetTimer()
			for range b.N {
				if err := disp.ProcessBatch(ctx); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				res, err := db.Exec(`DELETE FROM deployments WHERE status = 'starting'`)
				if err != nil {
					b.Fatal(err)
				}
				if handed, _ := res.RowsAffected(); handed != 1 {
					b.Fatalf("the claim handed %d attempts to the worker, want 1", handed)
				}
				insertBenchAttempts(b, db, payload, 1, "pending")
				b.StartTimer()
			}
		})
	}
}

// insertBenchAttempts inserts count attempts in status, due one minute ago,
// of the bench tenants in turn and of 100 runs.
func insertBenchAttempts(tb testing.TB, db *sqlx.DB, payload []byte, count int, status string) {
	tb.Helper()
	if _, err := db.Exec(`
		WITH runs AS (
		    SELECT array_agg(('00000000-0000-0000-0000-' || lpad(r::text, 12, '0'))::uuid) AS ids
		    FROM generate_series(1, 100) r
		), rows AS (
		    SELECT g, gen_random_uuid() AS task, (SELECT ids FROM runs)[1 + g % 100] AS run
		    FROM generate_series(1, $2::int) g
		)
		INSERT INTO deployments (task_id, run_id, job_params, status, next_attempt_at, tenant_id)
		SELECT task, run,
		       jsonb_set(jsonb_set($1::jsonb, '{task_id}', to_jsonb(task::text)), '{run_id}', to_jsonb(run::text)),
		       $3, now() - interval '1 minute', ($4::text[])[1 + g % 4]
		FROM rows`, payload, count, status, pq.Array(benchTenants)); err != nil {
		tb.Fatal(err)
	}
}
