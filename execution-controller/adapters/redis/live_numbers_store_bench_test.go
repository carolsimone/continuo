//go:build integration

package redis_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/adapters/redis"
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
		numbers := portstest.LiveNumbersExample()
		numbers.SoFar.Queries = nil
		for i := range queries {
			numbers.SoFar.Queries = append(numbers.SoFar.Queries, pkgmodel.ListedQuery{Position: int64(i + 1), Kind: "SELECT",
				SentAfter: time.Duration(i) * 120 * time.Millisecond, Time: time.Duration(40+i) * time.Millisecond, Rows: new(int64(i))})
		}
		same := numbers
		same.SoFar.Queries, same.SameQueries = nil, true
		attempt := uuid.New()
		for _, op := range []struct {
			name string
			run  func() error
		}{
			{"changed", func() error { return store.Keep(ctx, attempt, numbers) }},
			{"same", func() error { return store.Keep(ctx, attempt, same) }},
			{"read", func() error { _, _, err := store.Read(ctx, attempt); return err }},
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
