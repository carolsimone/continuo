//go:build integration

package k8sjobs_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// heldJobs is how many Jobs the worker follows in the benchmark: the
// default Job capacity of a worker (WORKER_JOB_CAPACITY).
const heldJobs = 50

// BenchmarkACheckOf50HeldJobs measures one check of 50 held Jobs, the work
// the attempt owner does every 5 seconds (attempts.Config.Check): one Observe
// of each Job, each with a pod whose main container runs. It runs against the
// real API server, as the worker's ServiceAccount with client-go's default
// rate limit, which the worker's own client runs, once the watch's first list
// is done. It reports the requests one check sends the API server
// (requests/op). Run it with
//
//	go test -tags integration -run '^$' -bench ACheckOf50HeldJobs -benchtime 1x -count 10 ./adapters/k8sjobs/
func BenchmarkACheckOf50HeldJobs(b *testing.B) {
	f := newWorkerFixture(b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	names := runningJobs(b, f, heldJobs)
	require.NoError(b, f.jobs.Watch(ctx))
	f.requests.reset()

	b.ResetTimer()
	for range b.N {
		for _, name := range names {
			obs, err := f.jobs.Observe(ctx, name)
			require.NoError(b, err)
			require.True(b, obs.Started(), "the pod of %s runs", name)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(f.requests.total())/float64(b.N), "requests/op")
}
