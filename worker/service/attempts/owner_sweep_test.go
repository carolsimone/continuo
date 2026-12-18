package attempts_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The sweep that deletes the Jobs whose debugging window passed runs beside
// the loop that follows the held attempts: while Kubernetes holds the sweep's
// deletes back, as a client that waits at its rate limit does, an attempt that
// ends meanwhile has its exit record sealed and sent, and the sweep finishes
// once the deletes go through.
func TestAnAttemptEndsWhileTheSweepWaitsOnADelete(t *testing.T) {
	jobs := newFakeJobs()
	jobs.addStored("kept", 5, time.Now().Add(-time.Hour))
	release := jobs.holdDeletes()
	t.Cleanup(release)
	r := startWith(t, jobs, attempts.Config{JobTTL: time.Minute})
	require.Eventually(t, func() bool { return len(jobs.deletesStarted()) > 0 }, 5*time.Second, time.Millisecond,
		"the sweep starts deleting the Jobs whose window passed")

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", ended(0), "")
	rec := r.nextExit(t)

	assert.Equal(t, "a-1", rec.Attempt)
	require.NotNil(t, r.jobs.job("job-1").sealed, "the record is sealed on the Job while the sweep waits")
	assert.Len(t, jobs.deletesStarted(), 1, "the sweep still waits on its first delete")
	assert.True(t, jobs.holds("kept-0") && jobs.holds("kept-4"), "no Job of the sweep is deleted yet")

	release()
	require.Eventually(t, func() bool {
		return !slices.ContainsFunc([]string{"kept-0", "kept-1", "kept-2", "kept-3", "kept-4"}, jobs.holds)
	}, 5*time.Second, time.Millisecond, "the sweep deletes every Job whose window passed once Kubernetes lets it")
	assert.True(t, jobs.holds("job-1"), "the attempt's Job is kept for its debugging window")
}

// The sweep deletes at most CleanupRate Jobs a second, so a backlog of Jobs
// whose window passed takes no more of the Kubernetes client's rate limit
// than its share: 20 a second leave at least 50 ms between two deletes.
func TestTheSweepDeletesNoFasterThanItsRate(t *testing.T) {
	jobs := newFakeJobs()
	jobs.addStored("kept", 6, time.Now().Add(-time.Hour))
	startWith(t, jobs, attempts.Config{JobTTL: time.Minute, CleanupRate: 20})

	require.Eventually(t, func() bool { return len(jobs.deletesStarted()) == 6 }, 5*time.Second, time.Millisecond,
		"the sweep deletes every Job whose window passed")

	starts := jobs.deletesStarted()
	for i := 1; i < len(starts); i++ {
		// The sweep waits 50 ms from just before one delete to the next; the
		// fake notes each start a moment after the sweep called it.
		assert.GreaterOrEqual(t, starts[i].Sub(starts[i-1]), 49*time.Millisecond, "the gap before delete %d", i+1)
	}
}
