//go:build integration

package workerreports_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// BenchmarkClaimEarlierAttempts_FindsNoneAmongFinishedAttempts measures one
// pass of the claim of earlier attempts once every attempt is the worker's,
// the state it runs in between upgrades: the deployments table holds n ended
// attempts and 50 started attempts of the worker, and the pass claims none.
// It runs at two sizes ten times apart, so a pass that reads every row shows
// as growth.
//
//	go test -tags integration -run '^$' -bench FindsNoneAmongFinishedAttempts -count 10 -benchmem ./service/workerreports/
func BenchmarkClaimEarlierAttempts_FindsNoneAmongFinishedAttempts(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("ended=%d", n), func(b *testing.B) {
			db, cleanup := ectest.SetupPostgres(b)
			defer cleanup()
			for _, rows := range []struct {
				count                   int
				status, outcome, worker string
			}{{n, "'done'", "'ok'", "NULL"}, {50, "'starting'", "NULL", "'worker'"}} {
				if _, err := db.Exec(fmt.Sprintf(`
					INSERT INTO deployments (task_id, run_id, job_params, status, outcome, tenant_id, worker_id)
					SELECT gen_random_uuid(), gen_random_uuid(),
					       jsonb_build_object('job_name', 'dbt-x-' || g, 'task_id', gen_random_uuid()::text, 'attempt', 0),
					       %s, %s, 'acme', %s
					FROM generate_series(1, %d) g`, rows.status, rows.outcome, rows.worker, rows.count)); err != nil {
					b.Fatal(err)
				}
			}
			if _, err := db.Exec(`ANALYZE deployments`); err != nil {
				b.Fatal(err)
			}
			svc := workerreports.New(workerreports.Deps{
				NewUoW:   func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger()) },
				Uploader: &fakes.FakeLogUploader{}, StopMetrics: &countedStops{}, Intents: &notifiedWorkers{},
				Jobs: workerjobs.New(workerjobs.Deps{Recipes: &jobRecipes{}, Logger: logger()}), Outcomes: outcomes.NewRecorder(logger()),
				Logger: logger(),
			})
			ctx := context.Background()
			b.ResetTimer()
			for range b.N {
				claimed, err := svc.ClaimEarlierAttempts(ctx)
				if err != nil || claimed != 0 {
					b.Fatalf("claimed %d: %v", claimed, err)
				}
			}
		})
	}
}
