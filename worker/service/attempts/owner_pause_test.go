package attempts_test

import (
	"context"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/pausetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pauseSource names the switch the fake pause stands for.
const pauseSource = "the key paused of ConfigMap continuo-worker-settings"

// While the customer has paused the worker, a Run creates no Job: it is
// refused not_ready, its text saying the worker is paused, and the local
// record names the check pause. Once the pause ends, the next Run creates its
// Job, with no restart.
func TestWhilePausedEveryRunIsRefusedNamingThePauseUntilThePauseEnds(t *testing.T) {
	jobs := newFakeJobs()
	pause := pausetest.NewFake(pauseSource)
	pause.Pause()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready: paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)", rec.PlatformText)
	assert.False(t, jobs.holds("job-1"), "no Job is created")
	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
	assert.Equal(t, "not_ready", events[1]["rule"])
	assert.Equal(t, "pause", events[1]["check"])

	pause.Unpause()
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run is accepted once the pause ends")
	assert.Equal(t, uint64(2), m.Progress.AcceptedIntent)
	assert.True(t, jobs.holds("job-2"), "the Job is created")
}

// The pause is named even while the worker cannot tell whether its customer
// paused it: the worker takes no new Run then either.
func TestARunIsRefusedWhileTheWorkerCannotTellWhetherItIsPaused(t *testing.T) {
	jobs := newFakeJobs()
	pause := pausetest.NewFake(pauseSource)
	pause.Missing()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready: the worker cannot tell whether its customer paused it (the key paused of ConfigMap continuo-worker-settings): the ConfigMap is missing",
		rec.PlatformText)
	assert.False(t, jobs.holds("job-1"))
}

// A Job the worker follows when its customer pauses it runs on to its own
// end: the worker neither stops nor deletes it, and its exit record is sealed
// and sent as usual.
func TestAPauseLetsARunningJobFinish(t *testing.T) {
	jobs := newFakeJobs()
	pause := pausetest.NewFake(pauseSource)
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)

	pause.Pause()
	jobs.set("job-1", ended(0), "1 of 1 OK")
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending, "the Job ended on its own")
	assert.Empty(t, rec.Refusal)
	require.NotNil(t, jobs.job("job-1").sealed, "the record is sealed on its Job")
	assert.True(t, jobs.holds("job-1"), "the pause deletes no Job: it stays for its debugging window")
}

// A Run sent again for a Job the worker follows is answered as before while
// the worker is paused: the pause decides whether a Job is created, never the
// fate of one the worker follows.
func TestARunSentAgainIsAnsweredAsBeforeWhilePaused(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		StartTimeout: time.Hour, Deadline: time.Hour}, live: attempt.Observation{JobPresent: true}}
	pause := pausetest.NewFake(pauseSource)
	pause.Pause()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of a Job the worker follows is reported accepted")
	assert.Equal(t, uint64(1), m.Progress.AcceptedIntent)
	for _, e := range r.record.events() {
		assert.NotEqual(t, "recipe_refused", e["event"])
	}
}

// A Stop ends its attempt while the worker is paused: the pause stops no
// stop.
func TestAStopEndsItsAttemptWhilePaused(t *testing.T) {
	jobs := newFakeJobs()
	pause := pausetest.NewFake(pauseSource)
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)

	pause.Pause()
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending)
	assert.False(t, jobs.holds("job-1"), "the stopped attempt's Job is deleted")
}

// The pause is named before a clock that is off: the customer's decision is
// why the worker takes no new Run, whatever its clock says, and the
// connector reports the failed check pause in the same state.
func TestThePauseIsNamedBeforeAClockThatIsOff(t *testing.T) {
	jobs := newFakeJobs()
	pause := pausetest.NewFake(pauseSource)
	pause.Pause()
	var gauge clock.Gauge
	now := time.Now()
	gauge.Note(now, now.Add(15*time.Second))
	r := startWith(t, jobs, attempts.Config{}, attempts.WithPause(pause), attempts.WithClock(&gauge))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready: paused by the customer (the key paused of ConfigMap continuo-worker-settings is true)", rec.PlatformText)
	assert.False(t, jobs.holds("job-1"))
}
