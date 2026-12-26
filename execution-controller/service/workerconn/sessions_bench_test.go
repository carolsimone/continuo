//go:build integration

package workerconn_test

import (
	"context"
	"fmt"
	"testing"

	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
)

// BenchmarkSessions_Renew times one renewal of the leases an instance holds,
// of 1 and of 10 workers, and BenchmarkSessions_Open one worker's Hello taking
// its lease, against the real execution-controller Postgres.
//
// Run from execution-controller, with `make test-deps-up` running and the
// database settings `make test-go` passes:
//
//	POSTGRES_HOST=localhost POSTGRES_PORT=$PG_HOST_PORT POSTGRES_DB=continuo_execution \
//	  POSTGRES_USER=continuo_svc POSTGRES_PASSWORD=continuo DB_SSLMODE=disable \
//	  go test -tags integration -run '^$' -bench 'BenchmarkSessions_' -benchmem -count 10 ./service/workerconn/
func BenchmarkSessions_Renew(b *testing.B) {
	for _, workers := range []int{1, 10} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			db, cleanup := ectest.SetupPostgres(b)
			defer cleanup()
			ctx := context.Background()
			s := sessionsOn(db)
			for i := range workers {
				id := domain.Identity{TenantID: fmt.Sprintf("tenant-%d", i), WorkerID: "worker"}
				if _, _, err := s.Open(ctx, id, helloOf(id), ""); err != nil {
					b.Fatal(err)
				}
			}
			b.ResetTimer()
			for range b.N {
				if err := s.Renew(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkSessions_Open(b *testing.B) {
	db, cleanup := ectest.SetupPostgres(b)
	defer cleanup()
	ctx := context.Background()
	s := sessionsOn(db)
	b.ResetTimer()
	for range b.N {
		if _, _, err := s.Open(ctx, acme, helloOf(acme), ""); err != nil {
			b.Fatal(err)
		}
	}
}
