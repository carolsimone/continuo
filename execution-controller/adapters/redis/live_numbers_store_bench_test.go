//go:build integration

package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// BenchmarkLiveNumbersStore times what the live numbers of one running attempt cost
// execution-controller in a second: taking them when the query list changed
// (changed) and when it did not (same), and the read of each open watch (read). The
// list holds 20 queries, or 300, the most a pod sends. The store is the Redis of
// make test-go, logged in as execution-controller, so an operation is one round trip
// to it and the reading or the writing of the JSON.
//
// Run from execution-controller, with `make test-deps-up` running and the Redis
// address `make test-go` passes (`make -n test-go COMPONENT=execution-controller
// SKIP_DEPS=1` prints it):
//
//	REDIS_ADDR=localhost:<port> go test -tags integration -run '^$' -bench LiveNumbersStore -count 10 -benchmem ./adapters/redis/
func BenchmarkLiveNumbersStore(b *testing.B) {
	store := redis.NewLiveNumbersStore(executionControllerRedis(b), time.Minute)
	ctx := context.Background()
	for _, queries := range []int{20, 300} {
		numbers := numbersWithQueries(queries)
		same := numbers
		same.SoFar.Queries, same.SameQueries = nil, true
		attempt := uuid.New()
		for _, op := range []struct {
			name string
			run  func() error
		}{
			{"changed", func() error { return store.Keep(ctx, attempt, numbers) }},
			{"same", func() error { return store.Keep(ctx, attempt, same) }},
			{"read", func() error { _, err := store.Read(ctx, attempt); return err }},
		} {
			b.Run(fmt.Sprintf("queries=%d/%s", queries, op.name), func(b *testing.B) {
				for b.Loop() {
					if err := op.run(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// BenchmarkLiveNumbersOfRun times the read a run's page makes every 5 seconds: the live
// numbers of all the running attempts of the run, 5 or 50 of them, each with a list of 20
// queries. It is one round trip whatever their number, so what grows with them is the reading
// of the JSON.
//
//	REDIS_ADDR=localhost:<port> go test -tags integration -run '^$' -bench LiveNumbersOfRun -count 10 -benchmem ./adapters/redis/
func BenchmarkLiveNumbersOfRun(b *testing.B) {
	store := redis.NewLiveNumbersStore(executionControllerRedis(b), time.Minute)
	ctx := context.Background()
	numbers := numbersWithQueries(20)
	for _, running := range []int{5, 50} {
		attempts := make([]uuid.UUID, running)
		for i := range attempts {
			attempts[i] = uuid.New()
			if err := store.Keep(ctx, attempts[i], numbers); err != nil {
				b.Fatal(err)
			}
		}
		b.Run(fmt.Sprintf("attempts=%d", running), func(b *testing.B) {
			for b.Loop() {
				held, err := store.Read(ctx, attempts...)
				if err != nil || len(held) != running {
					b.Fatal(len(held), err)
				}
			}
		})
	}
}

// numbersWithQueries are live numbers whose list holds that many queries.
func numbersWithQueries(queries int) model.KeptNumbers {
	numbers := portstest.LiveNumbersExample()
	numbers.SoFar.Queries = nil
	for i := range queries {
		numbers.SoFar.Queries = append(numbers.SoFar.Queries, pkgmodel.ListedQuery{Position: int64(i + 1), Kind: "SELECT",
			SentAfter: time.Duration(i) * 120 * time.Millisecond, Time: time.Duration(40+i) * time.Millisecond, Rows: new(int64(i))})
	}
	return numbers
}
