package attempts_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeLiveOutput keeps, by attempt, the last read the owner handed it and
// whether the owner released the attempt: what the owner tells the live
// output is the owner's output, which the tests check. Its real
// counterpart, liveoutput.Service, is a use case with no dependency a test
// cannot run, tested on its own over fakes of the log and of
// execution-controller.
type fakeLiveOutput struct {
	mu       sync.Mutex
	last     map[string]attempt.Observation
	released map[string]bool
}

func newFakeLiveOutput() *fakeLiveOutput {
	return &fakeLiveOutput{last: map[string]attempt.Observation{}, released: map[string]bool{}}
}

func (l *fakeLiveOutput) Seen(_ context.Context, att string, obs attempt.Observation) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last[att] = obs
}

func (l *fakeLiveOutput) Release(att string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.released[att] = true
}

func (l *fakeLiveOutput) state(att string) (attempt.Observation, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last[att], l.released[att]
}

// Each read of a held attempt's Job reaches the live output, the read that
// shows its containers ended included, and the attempt is released once its
// exit record is sealed.
func TestTheLiveOutputSeesEveryReadAndIsReleasedOnceTheRecordIsSealed(t *testing.T) {
	r := start(t, newFakeJobs())
	live := r.live
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	at := time.Now()
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Running",
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at}}}}, "")
	r.next(t)
	require.Eventually(t, func() bool {
		obs, _ := live.state("a-1")
		return len(obs.Pods) == 1 && obs.Pods[0].Main.StartedAt != nil
	}, 5*time.Second, 5*time.Millisecond, "the read that shows the main container running")
	_, released := live.state("a-1")
	assert.False(t, released)

	r.jobs.set("job-1", ended(1), "Database Error")
	r.nextExit(t)
	require.Eventually(t, func() bool { _, released := live.state("a-1"); return released }, 5*time.Second, 5*time.Millisecond)
	obs, _ := live.state("a-1")
	assert.True(t, obs.Pods[0].Main.Terminated, "the read that shows the container ended")
}
