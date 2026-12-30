package attempts_test

import (
	"context"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noRoom is a Job whose pod no machine has room for.
func noRoom() attempt.Observation {
	obs := waiting()
	obs.Pods[0].NoMachineReason = "0/3 nodes are available: 3 Insufficient memory."
	return obs
}

// movedClock is a clock a test moves by hand, ahead of the test's own.
type movedClock struct {
	mu    sync.Mutex
	ahead time.Duration
}

func (c *movedClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.ahead)
}

func (c *movedClock) moveTo(ahead time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ahead = ahead
}

// A Job that may wait 60 minutes for a machine is left alone while it waits,
// its start timeout and its deadline counting from the moment its pod got a
// machine: only then does the worker end the attempt, by the limit that
// passed. The live read decides, so a machine that came at the last moment
// keeps the Job.
func TestAnAttemptIsEndedByTheTimeLimitThatPassed(t *testing.T) {
	since := func(ago time.Duration) time.Time { return time.Now().Add(-ago) }
	creating := func(ago time.Duration) attempt.Observation {
		return onMachine(waitingOn("ContainerCreating"), "machine-1", since(ago))
	}
	hangs := onMachine(running(since(76*time.Minute)), "machine-1", since(77*time.Minute))
	for name, c := range map[string]struct {
		age          time.Duration
		copied, live attempt.Observation
		ending       pkgmodel.WorkerEnding
		text         string
	}{
		"it waits 30 minutes for a machine":      {age: 30 * time.Minute, copied: noRoom(), live: noRoom()},
		"its Job has no pod yet":                 {age: 30 * time.Minute, copied: attempt.Observation{JobPresent: true}, live: attempt.Observation{JobPresent: true}},
		"it got a machine at the last moment":    {age: 61 * time.Minute, copied: noRoom(), live: creating(time.Second)},
		"it starts after a wait of 50 minutes":   {age: 60 * time.Minute, copied: creating(10 * time.Minute), live: creating(10 * time.Minute)},
		"its container runs after a long wait":   {age: 100 * time.Minute, copied: onMachine(running(since(40*time.Minute)), "machine-1", since(41*time.Minute)), live: onMachine(running(since(40*time.Minute)), "machine-1", since(41*time.Minute))},
		"no machine had room for it in time":     {age: 61 * time.Minute, copied: noRoom(), live: noRoom(), ending: pkgmodel.WorkerEndingMachineTimeout, text: "no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory."},
		"Kubernetes created no pod in time":      {age: 61 * time.Minute, copied: attempt.Observation{JobPresent: true}, live: attempt.Observation{JobPresent: true}, ending: pkgmodel.WorkerEndingMachineTimeout, text: "no machine for 60 minutes: the Job has no pod: a missing Job ServiceAccount, a ResourceQuota, a LimitRange or an admission policy keeps Kubernetes from creating one"},
		"its pod started nothing on its machine": {age: 30 * time.Minute, copied: creating(16 * time.Minute), live: creating(16 * time.Minute), ending: pkgmodel.WorkerEndingStartTimeout, text: "no container of the pod had started 15 minutes after it got its machine"},
		"its pod hangs past its own deadline":    {age: 78 * time.Minute, copied: hangs, live: hangs, ending: pkgmodel.WorkerEndingDeadlineExceeded, text: "the pod ran past its deadline of 1h15m0s and Kubernetes had not stopped it"},
	} {
		t.Run(name, func(t *testing.T) {
			jobs := newFakeJobs()
			job := jobOne(time.Now().Add(-c.age), c.copied, c.live)
			job.held.Limits.Machine = 60 * time.Minute
			jobs.jobs["job-1"] = job
			r := start(t, jobs)

			if c.ending == "" {
				time.Sleep(100 * time.Millisecond)
				assert.False(t, jobs.job("job-1").deleted, "the Job stands")
				assert.Nil(t, jobs.job("job-1").held.Judged, "no judgement is noted on the Job")
				return
			}
			rec := r.nextExit(t)
			assert.Equal(t, c.ending, rec.Ending)
			assert.Equal(t, c.text, rec.PlatformText)
			assert.True(t, jobs.job("job-1").deleted, "the Job is deleted")
		})
	}
}

// A machine the worker saw the pod get counts once the pod is gone: the wait
// is over, so the attempt does not end for a machine it had.
func TestAnAttemptSeenOnAMachineIsNotJudgedWithoutOneWhenItsPodIsGone(t *testing.T) {
	clock := &movedClock{}
	jobs := newFakeJobs()
	on := onMachine(waitingOn("ContainerCreating"), "machine-1", time.Now())
	job := jobOne(time.Now().Add(-59*time.Minute), on, on)
	job.held.Limits.Machine = 60 * time.Minute
	jobs.jobs["job-1"] = job
	r := startWith(t, jobs, attempts.Config{}, attempts.WithNow(clock.now))
	m := r.next(t)
	require.NotNil(t, m.Progress)
	require.Equal(t, "machine-1", m.Progress.Telemetry.MachineName)

	jobs.set("job-1", attempt.Observation{JobPresent: true}, "")
	clock.moveTo(5 * time.Minute)
	time.Sleep(100 * time.Millisecond)
	assert.Nil(t, jobs.job("job-1").held.Judged)

	clock.moveTo(16 * time.Minute)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, r.nextExit(t).Ending)
}

// A Run's recipe gives its Job the machine timeout, and a worker that starts
// again while the Job waits goes on counting from the Job's creation.
func TestARestartedWorkerGoesOnCountingTheWaitForAMachine(t *testing.T) {
	clock := &movedClock{}
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithNow(clock.now))
	intent := run(1, "a-1", "job-1")
	intent.Run.Recipe.Job.MachineTimeoutSeconds = 3600
	require.NoError(t, r.owner.Take(context.Background(), intent))
	require.NotNil(t, r.next(t).Progress, "the Run is accepted")
	jobs.set("job-1", noRoom(), "")

	clock.moveTo(59 * time.Minute)
	time.Sleep(100 * time.Millisecond)
	require.Nil(t, jobs.job("job-1").held.Judged, "the Job waits past its start timeout")
	r.stop()

	restarted := startWith(t, jobs, attempts.Config{}, attempts.WithNow(clock.now))
	time.Sleep(100 * time.Millisecond)
	require.Nil(t, jobs.job("job-1").held.Judged, "the Job still waits after the restart")

	clock.moveTo(61 * time.Minute)
	rec := restarted.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingMachineTimeout, rec.Ending)
	assert.Equal(t, "no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory.", rec.PlatformText)
}

// A Job the worker created under a recipe with no machine timeout, a
// dependents drop's, ends start_timeout by the time since its creation, the
// wait for a machine included.
func TestAJobWithNoMachineTimeoutCountsItsWaitInItsStartTimeout(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now().Add(-21 * time.Second),
		Limits: attempt.Limits{Start: 20 * time.Second, Deadline: 30 * time.Second}}, live: noRoom(), copied: noRoom()}
	rec := start(t, jobs).nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, rec.Ending)
	assert.Equal(t, "no container of the pod had started 20s after the Job was created", rec.PlatformText)
}
