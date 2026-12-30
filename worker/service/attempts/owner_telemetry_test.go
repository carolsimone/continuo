package attempts_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// threeSecondsAhead is the gauge of a worker whose clock is 3 seconds ahead of
// continuo's server time.
func threeSecondsAhead() *clock.Gauge {
	var gauge clock.Gauge
	gauge.Note(clockAhead(3 * time.Second))
	return &gauge
}

// Times on the clock of a worker that is 3 seconds ahead, and the same times
// in continuo's server time.
var (
	workerCreated  = time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	workerPlaced   = time.Date(2026, 12, 23, 9, 0, 1, 480_000_000, time.UTC)
	createdOnTheDB = time.Date(2026, 12, 23, 8, 59, 57, 0, time.UTC)
	placedOnTheDB  = time.Date(2026, 12, 23, 8, 59, 58, 480_000_000, time.UTC)
)

// fiveSecondsLater is the time of a worker that looks at a Job created at
// workerCreated soon after.
func fiveSecondsLater() time.Time { return workerCreated.Add(5 * time.Second) }

// checkShowed waits until the owner's last check of attempt att read what shown
// accepts, so no check of an earlier change is still under way.
func (r rig) checkShowed(t *testing.T, att string, shown func(attempt.Observation) bool) {
	t.Helper()
	require.Eventually(t, func() bool {
		obs, _ := r.live.state(att)
		return shown(obs)
	}, 5*time.Second, time.Millisecond, "the owner checked the change")
}

// heldJob is the Job of attempt att, created at workerCreated, that shows obs.
func heldJob(name, att string, obs attempt.Observation) *fakeJob {
	return &fakeJob{held: ports.HeldJob{Name: name, Attempt: att, Intent: 1, CreatedAt: workerCreated,
		Limits: attempt.Limits{Start: 15 * time.Minute, Deadline: 75 * time.Minute}}, live: obs, copied: obs}
}

// The worker tells when the call that created the Job returned, on its own
// clock and to the millisecond, in continuo's server time. Here its clock is
// an hour off the Job's creation time, and Kubernetes answers after 50 ms.
func TestARunTellsWhenItsJobWasCreated(t *testing.T) {
	jobs := newFakeJobs()
	jobs.createDelay = 50 * time.Millisecond
	workerClock := func() time.Time { return time.Now().Add(-time.Hour) }
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()), attempts.WithNow(workerClock))
	asked := workerClock()
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	accepted := r.next(t).Progress

	require.NotNil(t, accepted)
	assert.Equal(t, uint64(1), accepted.AcceptedIntent)
	assert.WithinRange(t, accepted.Telemetry.JobCreatedAt.Add(3*time.Second), asked.Add(49*time.Millisecond), workerClock())
	assert.Empty(t, accepted.Telemetry.PodName, "the Job has no pod yet")
}

// A Job the worker finds in Kubernetes when it acts on the Run, which a try
// left there whose answer never arrived, was created before the worker heard
// of it: the worker tells the creation time Kubernetes gives.
func TestARunThatFindsItsJobTellsWhenKubernetesCreatedIt(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()), attempts.WithNow(fiveSecondsLater))
	jobs.mu.Lock()
	jobs.jobs["job-1"] = heldJob("job-1", "a-1", attempt.Observation{JobPresent: true})
	jobs.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	assert.Equal(t, attempt.Telemetry{JobCreatedAt: createdOnTheDB}, r.next(t).Progress.Telemetry)
}

// A worker that restarted missed both moments of a Job it finds: it tells the
// times Kubernetes gives.
func TestARestartedWorkerTellsTheTimesKubernetesGives(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = heldJob("job-1", "a-1", onMachine(waiting(), "machine-1", workerPlaced))
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()), attempts.WithNow(fiveSecondsLater))

	assert.Equal(t, attempt.Telemetry{JobCreatedAt: createdOnTheDB, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"},
		r.next(t).Progress.Telemetry)
}

// The worker tells that the pod has a machine once a change shows it, and once
// only; every later Progress of the attempt repeats what the ones before it
// told, so a lost one takes nothing with it.
func TestTheMachineIsToldAsItHappensAndRepeatedAfter(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	r.jobs.set("job-1", waiting(), "")
	r.nothingFor(t, 50*time.Millisecond)

	r.jobs.set("job-1", onMachine(waiting(), "machine-1", workerPlaced), "")
	placed := r.next(t).Progress
	want := attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"}
	assert.Equal(t, protocol.Progress{Attempt: "a-1", AcceptedIntent: 1, Telemetry: want}, *placed)

	started := time.Now()
	r.jobs.set("job-1", onMachine(running(started), "machine-1", workerPlaced), "")
	runs := r.next(t).Progress
	assert.Equal(t, want, runs.Telemetry)
	assert.Equal(t, &protocol.ContainerRunning{Container: "dbt-job", Main: true, Since: started}, runs.Running)
	r.jobs.set("job-1", onMachine(running(started), "machine-1", workerPlaced), "")
	r.nothingFor(t, 50*time.Millisecond)
}

// slowDisk takes 50 ms to write each line of the worker's local record.
type slowDisk struct{}

func (slowDisk) Write(line []byte) (int, error) {
	time.Sleep(50 * time.Millisecond)
	return len(line), nil
}

// The worker tells once that it acted on a Run, though it checks its attempts
// every 10 ms while it writes its local record: each Progress costs
// execution-controller a transaction.
func TestARunIsToldAcceptedOnce(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithRecord(slog.New(slog.NewJSONHandler(slowDisk{}, nil))))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	assert.Equal(t, uint64(1), r.next(t).Progress.AcceptedIntent)
	r.nothingFor(t, 100*time.Millisecond)
}

// A pod that waits for a machine is named at the next periodic check, once, so
// a person can look the pod up in the cluster's own events meanwhile.
func TestAPodThatWaitsForAMachineIsNamedAtTheNextCheck(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	r.jobs.set("job-1", waiting(), "")

	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-0"}, r.next(t).Progress.Telemetry)
	r.nothingFor(t, 50*time.Millisecond)
}

// placedWithNoTime is a Job whose pod has a machine while nothing says since
// when: the pod got it without the scheduler, and the watch has yet to show it.
func placedWithNoTime() attempt.Observation {
	obs := waiting()
	obs.Pods[0].MachineName = "machine-1"
	return obs
}

// A machine nothing says the time of yet is not told at once: the time most
// often follows within moments, and one Progress then tells both.
func TestAMachineIsToldTogetherWithItsTime(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	r.jobs.set("job-1", placedWithNoTime(), "")
	r.nothingFor(t, 50*time.Millisecond)

	r.jobs.set("job-1", onMachine(waiting(), "machine-1", workerPlaced), "")

	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"},
		r.next(t).Progress.Telemetry)
}

// A machine nothing says the time of is told at the next periodic check, once,
// and its time as soon as a read gives one.
func TestAMachineWithNoTimeIsToldAtTheNextCheck(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	want := attempt.Telemetry{JobCreatedAt: r.next(t).Progress.Telemetry.JobCreatedAt, PodName: "job-1-0", MachineName: "machine-1"}
	r.jobs.set("job-1", placedWithNoTime(), "")

	assert.Equal(t, want, r.next(t).Progress.Telemetry)
	r.nothingFor(t, 50*time.Millisecond)

	r.jobs.set("job-1", onMachine(waiting(), "machine-1", workerPlaced), "")
	want.PodHasMachineAt = placedOnTheDB
	assert.Equal(t, want, r.next(t).Progress.Telemetry)
}

// The exit record of an attempt that ended before its pod got a machine names
// the pod, which no Progress told.
func TestTheRecordOfAnAttemptThatGotNoMachineNamesItsPod(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, JobFailed: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Main: attempt.Container{Name: "dbt-job"}}}}, "")

	ended := r.next(t).Exit
	require.NotNil(t, ended)
	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0"}, ended.Telemetry)
}

// The live read a stop makes can be the only one to show the machine of the
// attempt's pod: the watch has yet to deliver it, and the pod goes with the Job
// the stop deletes. The exit record tells it, since the time of that read.
func TestTheReadBeforeAStopTellsThePodsMachine(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", waiting(), "")
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 })
	asked := time.Now()
	placed := waiting()
	placed.Pods[0].MachineName, placed.Pods[0].ScheduledAt = "machine-1", asked.Truncate(time.Second)
	r.jobs.setLive("job-1", placed)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))

	stopped := r.nextExit(t).Telemetry
	assert.Equal(t, "job-1-0", stopped.PodName)
	assert.Equal(t, "machine-1", stopped.MachineName)
	assert.WithinRange(t, stopped.PodHasMachineAt.Add(3*time.Second), asked.Add(-time.Millisecond), time.Now())
}

// The pod of a stopped attempt can get its machine while the stop waits for the
// pod to go, and be gone before the next check: the exit record tells what the
// stop saw meanwhile.
func TestAStopThatWaitsTellsThePodsMachine(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", waiting(), "")
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 })
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return o.JobDeleting })
	placed := onMachine(waiting(), "machine-1", workerPlaced)
	placed.JobDeleting = true
	jobs.setQuietly("job-1", placed)
	require.Eventually(t, func() bool { return r.owner.Snapshot()[0].Progress.Telemetry.MachineName != "" }, 5*time.Second, time.Millisecond,
		"the stop saw the machine")

	jobs.set("job-1", attempt.Observation{}, "")

	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, r.nextExit(t).Telemetry)
}

// While a stop waits, the watch can show the Job being deleted before it shows
// the Job's pod at all: the attempt looks ended, and only the live read made
// before the stop goes on shows the pod and its machine. The exit record tells
// them.
func TestTheReadBeforeAStopGoesOnTellsThePodsMachine(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", waiting(), "")
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 })
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return o.JobDeleting })
	placed := onMachine(waiting(), "machine-1", workerPlaced)
	placed.JobDeleting = true
	jobs.mu.Lock()
	jobs.jobs["job-1"].live, jobs.jobs["job-1"].copied = placed, attempt.Observation{JobPresent: true, JobDeleting: true}
	jobs.mu.Unlock()
	require.Eventually(t, func() bool { return r.owner.Snapshot()[0].Progress.Telemetry.MachineName != "" }, 5*time.Second, time.Millisecond,
		"the stop read the machine live")

	jobs.set("job-1", attempt.Observation{}, "")

	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, r.nextExit(t).Telemetry)
}

// Before a check ends an attempt it reads the Job live, and Kubernetes may have
// deleted the pod by then: the exit record tells what the watch's copy showed.
func TestAPodGoneFromTheLiveReadOfACheckIsStillTold(t *testing.T) {
	r := followed(t, time.Minute, onMachine(ended(0), "machine-1", workerPlaced), attempt.Observation{})

	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, r.nextExit(t).Telemetry)
}

// While the worker has not measured its clock, a moment it told could not be
// compared with a time of another clock: it tells the names alone.
func TestMomentsAreLeftOutWhileTheClockIsNotMeasured(t *testing.T) {
	r := startWith(t, newFakeJobs(), attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	assert.Zero(t, r.next(t).Progress.Telemetry)
	r.jobs.set("job-1", onMachine(waiting(), "machine-1", workerPlaced), "")

	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, r.next(t).Progress.Telemetry)
}

// queuePlaces is how many of the owner's messages wait for the connector at
// most.
const queuePlaces = 256

// placedWhileTheQueueWasFull is an owner with the settings of cfg that saw the
// pod of attempt a-1 get its machine while the queue to the connector was full
// of the accepted progress of as many attempts.
func placedWhileTheQueueWasFull(t *testing.T, cfg attempts.Config) rig {
	t.Helper()
	r := startWith(t, newFakeJobs(), cfg)
	for i := uint64(1); i <= queuePlaces; i++ {
		require.NoError(t, r.owner.Take(context.Background(), run(i, fmt.Sprintf("a-%d", i), fmt.Sprintf("job-%d", i))))
	}
	require.Eventually(t, func() bool { return len(r.owner.Out()) == queuePlaces }, 5*time.Second, time.Millisecond, "the queue is full")
	r.jobs.set("job-1", onMachine(waiting(), "machine-1", workerPlaced), "")
	r.checkShowed(t, "a-1", func(o attempt.Observation) bool { return len(o.Pods) == 1 && o.Pods[0].MachineName != "" })
	return r
}

// What the owner could not tell while the queue to the connector was full, it
// tells at the next periodic check.
func TestWhatAFullQueueKeptBackIsToldAtTheNextCheck(t *testing.T) {
	r := placedWhileTheQueueWasFull(t, attempts.Config{})

	for range queuePlaces {
		require.Empty(t, r.next(t).Progress.Telemetry.MachineName, "queued before the pod got its machine")
	}
	assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, r.next(t).Progress.Telemetry)
}

// An attempt that ends while the queue to the connector is full loses nothing:
// its exit record tells all the worker saw of it each time it is sent.
func TestWhatAFullQueueKeptBackGoesWithTheRecordOfAnEndedAttempt(t *testing.T) {
	r := placedWhileTheQueueWasFull(t, attempts.Config{Resend: 20 * time.Millisecond})
	r.jobs.set("job-1", onMachine(ended(0), "machine-1", workerPlaced), "")
	require.Eventually(t, func() bool { return r.jobs.job("job-1").sealed != nil }, 5*time.Second, time.Millisecond, "the attempt ended")

	for range queuePlaces {
		require.Empty(t, r.next(t).Progress.Telemetry.MachineName, "queued before the pod got its machine")
	}
	for range 2 {
		sent := r.next(t).Exit
		require.NotNil(t, sent)
		assert.Equal(t, "a-1", sent.Attempt)
		assert.Equal(t, attempt.Telemetry{PodName: "job-1-0", MachineName: "machine-1"}, sent.Telemetry)
	}
}

// What a snapshot told is not told again: a worker that connects again after a
// while sends one message for each attempt it holds, not two.
func TestWhatASnapshotToldIsNotToldAgain(t *testing.T) {
	r := placedWhileTheQueueWasFull(t, attempts.Config{})

	require.Equal(t, "machine-1", r.owner.Snapshot()[0].Progress.Telemetry.MachineName)

	for range queuePlaces {
		r.next(t)
	}
	r.nothingFor(t, 100*time.Millisecond)
}
