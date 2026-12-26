//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/stretchr/testify/require"
)

// BenchmarkNumberAndList times listing every Run intent of a worker whose
// attempts still await their result, as the instance that holds the worker's
// lease does when the worker connects, with 10 and with 100 such attempts.
//
// Run from execution-controller, with `make test-deps-up` running and the
// database settings `make test-go` passes:
//
//	POSTGRES_HOST=localhost POSTGRES_PORT=$PG_HOST_PORT POSTGRES_DB=continuo_execution \
//	  POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
//	  go test -tags integration -run '^$' -bench 'BenchmarkNumberAndList' -benchmem -count 10 ./adapters/postgres/
func BenchmarkNumberAndList(b *testing.B) {
	for _, runs := range []int{10, 100} {
		b.Run(fmt.Sprintf("runs=%d", runs), func(b *testing.B) {
			db, cleanup := setupPostgres(b)
			defer cleanup()
			ctx := context.Background()
			lease := takeLease(b, db)
			readyAt := time.Now()
			dispatchedAt := readyAt.Add(time.Second)
			for range runs {
				cmd := validCmd()
				cmd.TenantID, cmd.ReleaseID, cmd.TaskReadyAt, cmd.DispatchedAt = acmeWorker.TenantID, "rel-9f2c4e71", &readyAt, &dispatchedAt
				d := model.NewDeployment(cmd, nil, readyAt)
				handToAcmeWorker(b, db, d)
				addRun(b, db, d)
			}
			sender := postgres.NewWorkerIntentSender(db)
			_, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
			require.NoError(b, err)
			b.ResetTimer()
			for range b.N {
				listed, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
				if err != nil {
					b.Fatal(err)
				}
				if len(listed) != runs {
					b.Fatalf("listed %d intents, want %d", len(listed), runs)
				}
			}
		})
	}
}
