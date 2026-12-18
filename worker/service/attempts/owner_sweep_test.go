package attempts_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keptNames returns the names addStored gives n Jobs of prefix.
func keptNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range n {
		names[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return names
}

// deletedTimes returns when Kubernetes took the deletion of each Job of names,
// in time order, once every one of them is deleted.
func deletedTimes(t *testing.T, jobs *fakeJobs, names []string) []time.Time {
	t.Helper()
	require.Eventually(t, func() bool { return !slices.ContainsFunc(names, jobs.holds) }, 5*time.Second, time.Millisecond,
		"the sweep deletes every Job whose window passed")
	var at []time.Time
	for _, name := range names {
		at = append(at, jobs.job(name).deletedAt)
	}
	slices.SortFunc(at, func(a, b time.Time) int { return a.Compare(b) })
	return at
}

// The sweep that deletes the Jobs whose debugging window passed runs beside
// the loop that follows the held attempts: while Kubernetes holds the sweep's
// deletes back, as a client that waits at its rate limit does, an attempt that
// ends meanwhile has its exit record sealed and sent, and the sweep finishes
// once the deletes go through.
func TestAnAttemptEndsWhileTheSweepWaitsOnADelete(t *testing.T) {
	jobs := newFakeJobs()
	kept := keptNames("kept", 5)
	jobs.addStored("kept", len(kept), time.Now().Add(-time.Hour))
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
	for _, name := range kept {
		assert.True(t, jobs.holds(name), "%s is not deleted yet: the sweep still waits on Kubernetes", name)
	}

	release()
	deletedTimes(t, jobs, kept)
	assert.True(t, jobs.holds("job-1"), "the attempt's Job is kept for its debugging window")
}

// The sweep deletes at most CleanupRate Jobs a second, so a backlog of Jobs
// whose window passed takes no more of the Kubernetes client's rate limit
// than its share: 20 a second leave at least 50 ms between two deletions.
func TestTheSweepDeletesNoFasterThanItsRate(t *testing.T) {
	jobs := newFakeJobs()
	kept := keptNames("kept", 6)
	jobs.addStored("kept", len(kept), time.Now().Add(-time.Hour))
	startWith(t, jobs, attempts.Config{JobTTL: time.Minute, CleanupRate: 20})

	at := deletedTimes(t, jobs, kept)

	// The sweep waits 50 ms from just before one delete to the next, so the
	// six deletions span at least 250 ms; the fake notes each a moment after
	// the sweep asked for it, so the test allows 50 ms for a busy machine.
	// Deletions with no wait span microseconds.
	assert.GreaterOrEqual(t, at[len(at)-1].Sub(at[0]), 200*time.Millisecond, "six deletions at 20 a second")
}

// The sweep keeps its rate from one cleanup to the next: a Job that comes due
// right after a cleanup deleted one waits, in the next cleanup, until the gap
// since that deletion passed, however soon the cleanup starts.
func TestTheSweepKeepsItsRateFromOneCleanupToTheNext(t *testing.T) {
	jobs := newFakeJobs()
	jobs.addStored("first", 1, time.Now().Add(-time.Hour))
	startWith(t, jobs, attempts.Config{JobTTL: time.Minute, Cleanup: 5 * time.Millisecond, CleanupRate: 10})
	first := deletedTimes(t, jobs, keptNames("first", 1))

	jobs.addStored("next", 1, time.Now().Add(-time.Hour))
	next := deletedTimes(t, jobs, keptNames("next", 1))

	// 10 deletions a second leave 100 ms between two of them; a cleanup that
	// forgot the last one would delete about 5 ms later.
	assert.GreaterOrEqual(t, next[0].Sub(first[0]), 50*time.Millisecond,
		"the gap since the last cleanup's deletion holds")
}
