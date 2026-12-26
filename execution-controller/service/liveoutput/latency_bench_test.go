//go:build integration

package liveoutput_test

import (
	"context"
	"encoding/binary"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// BenchmarkLiveOutputLatency times the live output path of the worker
// benchmark's loud tasks (W3) inside execution-controller: 50 attempts each
// print 10 MB, sent as fast as the buffer takes them in chunks of
// workerprotocol.OutputChunkBytes, while 5 watches each follow one of them.
// The buffer is the Redis of make test-go, logged in as execution-controller;
// the attempts are read from memory, since a watch reads them only every
// two seconds. Each chunk carries the time it was taken; a watch measures
// how long it took to reach it. One operation is one whole round; it reports
// the p50, p95 and p99 of that time over every chunk the watches received.
// The budget of the worker benchmark's loud tasks is a p95 under 1 second.
//
// Run from execution-controller, with `make test-deps-up` running and the
// Redis address `make test-go` passes (`make -n test-go
// COMPONENT=execution-controller SKIP_DEPS=1` prints it):
//
//	REDIS_ADDR=localhost:<port> go test -tags integration -run '^$' -bench LiveOutputLatency -count 10 -benchmem ./service/liveoutput/
func BenchmarkLiveOutputLatency(b *testing.B) {
	const (
		attempts      = 50
		viewers       = 5
		bytesEach     = 10 << 20
		maxBytes      = 2 << 20
		chunkBytes    = workerprotocol.OutputChunkBytes
		chunksEach    = bytesEach / chunkBytes
		watchReadWait = time.Second
	)
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		testdeps.Unavailable(b, "REDIS_ADDR not set — skipping the live output benchmark")
	}
	const login = "continuo_execution_controller"
	client := goredis.NewClient(&goredis.Options{Addr: addr, Username: login, Password: "local-" + login,
		PoolSize: attempts + viewers + 10})
	b.Cleanup(func() { _ = client.Close() })
	worker := workerconn.Identity{TenantID: "bench", WorkerID: "w1"}

	var latencies []time.Duration
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		reader := fakes.NewFakeAttemptWatchReader()
		svc := liveoutput.New(liveoutput.Config{ReadWait: watchReadWait}, ecredis.NewLiveOutputBuffer(client, maxBytes, time.Minute),
			ecredis.NewLiveNumbersStore(client, time.Minute), reader, slog.New(slog.DiscardHandler))
		tasks := make([]uuid.UUID, attempts)
		ids := make([]uuid.UUID, attempts)
		for i := range attempts {
			tasks[i], ids[i] = uuid.New(), uuid.New()
			reader.Put(nil, tasks[i], 0, model.WatchedAttempt{ID: ids[i], TenantID: worker.TenantID, WorkerID: worker.WorkerID,
				Status: pkgmodel.AttemptStatusRunning, WorkerUp: true})
			if _, _, err := svc.Open(context.Background(), worker, ids[i], "dbt-job", time.Now()); err != nil {
				b.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		var mu sync.Mutex
		var watching sync.WaitGroup
		for v := range viewers {
			watching.Add(1)
			go func() {
				defer watching.Done()
				_ = svc.Watch(ctx, tasks[v*attempts/viewers], 0, "", func(e model.WatchEvent) error {
					if e.Entry == nil || e.Entry.Kind != model.OutputPrinted {
						return nil
					}
					var written int64
					if _, err := binary.Decode(e.Entry.Data, binary.BigEndian, &written); err != nil {
						return nil
					}
					took := time.Since(time.Unix(0, written))
					mu.Lock()
					latencies = append(latencies, took)
					mu.Unlock()
					return nil
				})
			}()
		}
		time.Sleep(100 * time.Millisecond) // the watches are reading
		b.StartTimer()
		var writing sync.WaitGroup
		for i := range attempts {
			writing.Add(1)
			go func() {
				defer writing.Done()
				chunk := make([]byte, chunkBytes)
				for n := range chunksEach {
					if _, err := binary.Encode(chunk, binary.BigEndian, time.Now().UnixNano()); err != nil {
						b.Error(err)
						return
					}
					p := model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Offset: uint64(n * chunkBytes), Data: chunk}
					if err := svc.Take(context.Background(), ids[i], p); err != nil {
						b.Error(err)
						return
					}
				}
			}()
		}
		writing.Wait()
		b.StopTimer()
		time.Sleep(watchReadWait) // the watches read what is left
		cancel()
		watching.Wait()
		b.StartTimer()
	}
	b.StopTimer()
	if len(latencies) == 0 {
		b.Fatal("no watch received a chunk")
	}
	slices.Sort(latencies)
	at := func(q float64) float64 { return float64(latencies[int(q*float64(len(latencies)-1))].Milliseconds()) }
	b.ReportMetric(at(0.50), "p50-ms")
	b.ReportMetric(at(0.95), "p95-ms")
	b.ReportMetric(at(0.99), "p99-ms")
	b.ReportMetric(float64(len(latencies))/float64(b.N), "chunks-seen/op")
}
