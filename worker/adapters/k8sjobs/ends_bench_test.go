//go:build integration

package k8sjobs_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/require"
)

// attemptsAtOnce is how many attempts end at once in the benchmark, as when 6
// chains of short dbt Jobs run side by side and their attempts end together.
const attemptsAtOnce = 6

// BenchmarkTheEndsOfSixAttemptsAtOnce measures the requests that end 6
// attempts at once, each on its own goroutine as the attempt owner and the
// log followers send them: the live read of the Job and its pods before the
// record is built (ObserveLive), the sealed record (Seal) and the note that
// execution-controller stored it (MarkStored), 4 requests an attempt. It runs
// against the real API server, as the worker's ServiceAccount with the
// worker's own rate limit (apiservertest.WorkerConfig), and reports the
// requests one round sends (requests/op). Run it with
//
//	go test -tags integration -run '^$' -bench TheEndsOfSixAttemptsAtOnce -benchtime 5x -count 10 ./adapters/k8sjobs/
func BenchmarkTheEndsOfSixAttemptsAtOnce(b *testing.B) {
	f := newWorkerFixture(b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	names := runningJobs(b, f, attemptsAtOnce)
	f.requests.reset()

	b.ResetTimer()
	for range b.N {
		var wg sync.WaitGroup
		errs := make([]error, len(names))
		for i, name := range names {
			wg.Go(func() {
				_, err := f.jobs.ObserveLive(ctx, name)
				rec := attempt.Record{Attempt: name, Intent: 1, Ending: pkgmodel.WorkerEndingNone}.Sealed()
				errs[i] = errors.Join(err, f.jobs.Seal(ctx, name, rec), f.jobs.MarkStored(ctx, name, time.Now()))
			})
		}
		wg.Wait()
		require.NoError(b, errors.Join(errs...))
	}
	b.StopTimer()
	b.ReportMetric(float64(f.requests.total())/float64(b.N), "requests/op")
}
