package attempts_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func stop(number uint64, att string) protocol.Intent {
	return protocol.Intent{Number: number, Epoch: 1, Stop: &protocol.Stop{Attempt: att}}
}

func claim(number uint64, att string) protocol.Intent {
	return protocol.Intent{Number: number, Epoch: 1, Claim: &protocol.Claim{Attempt: att}}
}

// running is what a Job shows while its main container runs.
func running(at time.Time) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Running",
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at}}}}
}

// stoppedPods is what a Job shows once its pod finished after being sent
// SIGTERM, while the Job is still being deleted.
func stoppedPods() attempt.Observation {
	at := time.Now()
	return attempt.Observation{JobPresent: true, JobDeleting: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: 143, FinishedAt: &at}}}}
}

// nothingFor fails when the owner hands the connector a message within d.
func (r rig) nothingFor(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case m := <-r.owner.Out():
		t.Fatalf("the owner sent %+v", m)
	case <-time.After(d):
	}
}

// A Stop deletes the attempt's Job, and the intents after it wait until no
// pod of the stopped attempt can run: the Run after it creates nothing while
// the pod still terminates. The attempt ends with the word stopped.
func TestAStopWaitsForThePodsBeforeTheNextIntent(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-2", "job-2")))

	require.Eventually(t, func() bool { return jobs.job("job-1").deletes >= 1 }, 5*time.Second, 5*time.Millisecond)
	assert.True(t, jobs.job("job-1").judgedAtDelete, "the judgement is noted before the Job is deleted")
	time.Sleep(150 * time.Millisecond)
	jobs.mu.Lock()
	assert.Equal(t, 1, jobs.creates, "the Run after the Stop waits while the pod terminates")
	jobs.mu.Unlock()

	jobs.set("job-1", stoppedPods(), "")
	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 2 },
		5*time.Second, 5*time.Millisecond, "the Run is acted on once the pod is gone")
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending)
	assert.Equal(t, uint64(3), r.owner.DoneUpTo())
}

// A Stop that finds a pod still running keeps every intent after it waiting,
// however long the pod takes to stop: a retry never starts beside the pod of
// the attempt it replaces. The worker's "done up to" stays below the Stop
// until then, so a worker that restarts meanwhile is sent the Stop again.
func TestAStopKeepsLaterIntentsWaitingWhileAPodStillRuns(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := startWith(t, jobs, attempts.Config{StopWarn: 30 * time.Millisecond})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-2", "job-2")))

	time.Sleep(300 * time.Millisecond)
	jobs.mu.Lock()
	assert.Equal(t, 1, jobs.creates, "the Run after the Stop waits, however long the pod takes")
	jobs.mu.Unlock()
	assert.Equal(t, uint64(1), r.owner.DoneUpTo(), "the Stop is not done while a pod of its attempt may run")

	jobs.set("job-1", stoppedPods(), "")
	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 2 },
		5*time.Second, 5*time.Millisecond, "the Run is acted on once the pod is gone")
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 3 }, 5*time.Second, 5*time.Millisecond)
}

// A Stop of an attempt the worker does not follow still looks in Kubernetes: a
// Job of the attempt that exists after all (created while the worker was not
// looking) is deleted, and the intents after the Stop wait for its pods.
func TestAStopOfAnUntrackedAttemptDeletesAJobKubernetesStillHolds(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := start(t, jobs)
	jobs.mu.Lock()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: running(time.Now())}
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-2", "job-2")))

	require.Eventually(t, func() bool { return jobs.job("job-1").deletes >= 1 }, 5*time.Second, 5*time.Millisecond,
		"the Job the worker did not follow is deleted")
	time.Sleep(100 * time.Millisecond)
	jobs.mu.Lock()
	assert.Zero(t, jobs.creates, "the retry's Run waits while the old pod stops")
	jobs.mu.Unlock()

	jobs.set("job-1", stoppedPods(), "")
	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending)
	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 1 },
		5*time.Second, 5*time.Millisecond, "the Run is acted on once the pod is gone")
}

// An attempt whose pods all finished before the Stop reached the worker keeps
// its own result: nothing is judged and its Job is not deleted.
func TestAStopAfterTheAttemptEndedOnItsOwnKeepsItsResult(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.setQuietly("job-1", ended(0))

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Zero(t, jobs.job("job-1").deletes, "the Job of an attempt that ended is not deleted by the Stop")
	assert.Nil(t, jobs.job("job-1").held.Judged)

	jobs.changes <- "job-1"
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
	assert.True(t, rec.JobSucceeded)
}

// A Stop of an attempt the worker holds nothing of needs nothing: only the
// worker's "done up to" moves.
func TestAStopOfAnUnknownAttemptChangesNothingButDoneUpTo(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), stop(4, "a-9")))

	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 4 }, 5*time.Second, 5*time.Millisecond)
	r.nothingFor(t, 100*time.Millisecond)
	assert.Zero(t, jobs.creates)
}

// A Stop of an attempt that already ended sends its record again.
func TestAStopOfAnAttemptThatEndedSendsItsRecordAgain(t *testing.T) {
	jobs := newFakeJobs()
	jobs.taken["job-1"] = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))

	again := r.nextExit(t)
	assert.Equal(t, rec.Attempt, again.Attempt)
	assert.Equal(t, rec.Ending, again.Ending)
}

// A Claim of an attempt the worker follows reports it as a Run's progress
// does, with the main container's start and the attempt's telemetry, and
// starts nothing.
func TestAClaimOfAnAttemptTheWorkerFollowsReportsItsProgress(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	at := time.Date(2026, 12, 7, 9, 1, 2, 0, time.UTC)
	jobs.set("job-1", onMachine(running(at), "machine-1", workerPlaced), "")
	r.next(t)

	require.NoError(t, r.owner.Take(context.Background(), claim(2, "a-1")))

	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, protocol.Progress{Attempt: "a-1", AcceptedIntent: 1, DoneUpTo: 2, Running: &protocol.ContainerRunning{
		Container: "dbt-job", Main: true, Since: at}, Telemetry: attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placedOnTheDB,
		PodName: "job-1-0", MachineName: "machine-1"}}, *p)
	assert.Equal(t, 1, jobs.creates, "a Claim starts nothing")
}

// A Claim of an attempt whose exit record waits to be stored reports the
// attempt, and its record with its telemetry.
func TestAClaimOfAnAttemptWithASealedRecordReportsBoth(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(threeSecondsAhead()))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	created := r.next(t).Progress.Telemetry.JobCreatedAt
	jobs.set("job-1", onMachine(ended(0), "machine-1", workerPlaced), "done")
	rec := r.nextExit(t)

	require.NoError(t, r.owner.Take(context.Background(), claim(2, "a-1")))

	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, uint64(1), p.AcceptedIntent)
	again := r.nextExit(t)
	assert.Equal(t, rec, again)
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"}, again.Telemetry)
}

// A Claim of an attempt whose record execution-controller stored, on a Job
// the worker keeps for debugging, reports the attempt, and the record sealed on
// the Job with its telemetry.
func TestAClaimOfAStoredAttemptReadsItsJob(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-1", Intent: 4, Ending: pkgmodel.WorkerEndingNone,
		Telemetry: attempt.Telemetry{JobCreatedAt: workerCreated, PodHasMachineAt: workerPlaced, PodName: "job-1-0", MachineName: "machine-1"}}.Sealed()
	at := time.Now()
	jobs.jobs["job-1"] = heldJob("job-1", "a-1", ended(0))
	jobs.jobs["job-1"].held.Intent, jobs.jobs["job-1"].sealed, jobs.jobs["job-1"].storedAt = 4, &sealed, &at
	r := startWith(t, jobs, attempts.Config{JobTTL: time.Hour}, attempts.WithClock(threeSecondsAhead()))

	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-1")))

	p := r.next(t).Progress
	require.NotNil(t, p)
	assert.Equal(t, uint64(4), p.AcceptedIntent)
	sent := sealed
	sent.Telemetry = attempt.Telemetry{JobCreatedAt: createdOnTheDB, PodHasMachineAt: placedOnTheDB, PodName: "job-1-0", MachineName: "machine-1"}
	assert.Equal(t, protocol.Exit{Record: sent}, r.nextExit(t))

	// The answer waits to be stored like any sealed record: a snapshot lists
	// it, so an answer lost with its connection is sent again.
	var listed bool
	for _, m := range r.owner.Snapshot() {
		listed = listed || (m.Exit != nil && m.Exit.Digest == sealed.Digest)
	}
	assert.True(t, listed, "the snapshot carries the record until execution-controller stores it")
	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: sealed.Digest})
	for _, m := range r.owner.Snapshot() {
		assert.Nil(t, m.Exit, "a stored record is no longer carried")
	}
}

// A Claim of an attempt whose Job exists but that the worker did not follow
// (it was created behind its back) makes the worker follow it.
func TestAClaimOfAnUnfollowedJobFollowsIt(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	jobs.mu.Lock()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 4, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-1")))
	assert.Equal(t, uint64(4), r.next(t).Progress.AcceptedIntent)

	jobs.set("job-1", ended(0), "done")
	assert.Equal(t, "a-1", r.nextExit(t).Attempt, "the Job is followed to its end")
}

// A Claim of an attempt the worker holds neither a Job nor a record of is
// answered unknown_attempt, a record that waits to be stored like the one of
// a Run that got no Job, so "done up to" stays below it.
func TestAClaimOfAnUnknownAttemptIsAnsweredUnknown(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-9")))

	rec := r.nextExit(t)
	assert.Equal(t, "a-9", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingUnknownAttempt, rec.Ending)
	assert.Equal(t, uint64(5), rec.Intent)
	assert.Equal(t, uint64(5), rec.DoneUpTo)
	assert.Equal(t, uint64(4), r.owner.DoneUpTo())
	assert.Zero(t, jobs.creates, "a Claim starts nothing")

	r.owner.Stored(protocol.ExitStored{Attempt: "a-9", Digest: rec.Digest})
	assert.Equal(t, uint64(5), r.owner.DoneUpTo())
}

// A Claim that needs the Jobs Kubernetes cannot list at the moment is answered
// once it can. Until then "done up to" stays below it, so a worker that
// restarts meanwhile is sent the Claim again.
func TestAClaimWhoseJobsCannotBeListedIsAnsweredOnceTheyCan(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	jobs.failListing(errors.New("the server is down"))

	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-9")))

	r.nothingFor(t, 200*time.Millisecond)
	assert.Equal(t, uint64(4), r.owner.DoneUpTo(), "the Claim is not done while it is unanswered")

	jobs.failListing(nil)
	rec := r.nextExit(t)
	assert.Equal(t, "a-9", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingUnknownAttempt, rec.Ending)
	r.owner.Stored(protocol.ExitStored{Attempt: "a-9", Digest: rec.Digest})
	assert.Equal(t, uint64(5), r.owner.DoneUpTo())
}

// A Claim answered after Kubernetes lists the Jobs again reports the Job it
// finds, and "done up to" no longer waits for it.
func TestAClaimWhoseJobsCannotBeListedReportsTheJobItFindsLater(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	sealed := attempt.Record{Attempt: "a-7", Intent: 3, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.mu.Lock()
	jobs.jobs["job-7"] = &fakeJob{held: ports.HeldJob{Name: "job-7", Attempt: "a-7", Intent: 3, CreatedAt: time.Now()},
		live: ended(0), sealed: &sealed}
	jobs.mu.Unlock()
	jobs.failListing(errors.New("the server is down"))

	require.NoError(t, r.owner.Take(context.Background(), claim(5, "a-7")))
	r.nothingFor(t, 100*time.Millisecond)

	jobs.failListing(nil)
	m := r.next(t)
	require.NotNil(t, m.Progress)
	assert.Equal(t, "a-7", m.Progress.Attempt)
	assert.Equal(t, uint64(3), m.Progress.AcceptedIntent)
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 5 }, 5*time.Second, 5*time.Millisecond)
}

// While a Stop waits for its pods, the intents execution-controller sends again
// after each reconnect (everything above the held-back "done up to") are not
// queued twice: the queue never fills, so the connector's loop, which hands
// them over, keeps answering heartbeats however long the Stop takes.
func TestAnIntentAlreadyTakenIsNotQueuedAgain(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-2", "job-2")))
	require.Eventually(t, func() bool { return jobs.job("job-1").deletes >= 1 }, 5*time.Second, 5*time.Millisecond)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for i := 0; i < 1000; i++ {
		require.NoError(t, r.owner.Take(ctx, stop(2, "a-1")), "the Stop sent again after a reconnect")
		require.NoError(t, r.owner.Take(ctx, run(3, "a-2", "job-2")), "the Run sent again after a reconnect")
	}

	jobs.set("job-1", stoppedPods(), "")
	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 2 },
		5*time.Second, 5*time.Millisecond)
	jobs.mu.Lock()
	assert.Equal(t, 2, jobs.creates, "the Run waiting behind the Stop is acted on once")
	jobs.mu.Unlock()
}

// A Stop of an attempt the worker does not follow waits for Kubernetes to list
// the Jobs, and then stops the Job it finds there.
func TestAStopOfAnUntrackedAttemptWaitsForKubernetesToListTheJobs(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	jobs.mu.Lock()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: running(time.Now())}
	jobs.mu.Unlock()
	jobs.failListing(errors.New("the server is down"))

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, jobs.job("job-1").deletes, "nothing is deleted while the Jobs cannot be listed")
	assert.Equal(t, uint64(1), r.owner.DoneUpTo(), "the Stop is not done")

	jobs.failListing(nil)
	require.Eventually(t, func() bool { return jobs.job("job-1").deletes >= 1 }, 5*time.Second, 5*time.Millisecond)
}

// A Stop of an attempt whose Job holds a sealed record sends the record, and
// sends nothing when execution-controller stored it already.
func TestAStopOfAnUntrackedAttemptWithASealedRecordSendsItUnlessStored(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	sealed := attempt.Record{Attempt: "a-1", Intent: 1, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	stored := attempt.Record{Attempt: "a-2", Intent: 2, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	at := time.Now()
	jobs.mu.Lock()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: at}, live: ended(0), sealed: &sealed}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: at}, live: ended(0), sealed: &stored, storedAt: &at}
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), stop(3, "a-2")))
	r.nothingFor(t, 150*time.Millisecond)
	require.NoError(t, r.owner.Take(context.Background(), stop(4, "a-1")))
	assert.Equal(t, sealed.Digest, r.nextExit(t).Digest)
}

func stopRun(number uint64, runID string, atts ...string) protocol.Intent {
	return protocol.Intent{Number: number, Epoch: 1, StopRun: &protocol.StopRun{Run: runID, Attempts: atts}}
}

// runOf is a Run of attempt att whose Job is labelled with run runID.
func runOf(number uint64, runID, att, name string) protocol.Intent {
	in := run(number, att, name)
	in.Run.Recipe.Job.Labels = map[string]string{"app": "dbt-job", recipe.RunLabel: runID}
	return in
}

// A StopRun deletes the Job of every attempt of the run at once, the ones it
// names and one it does not name that carries the run's label, and acts on no
// later intent until no pod of any of them can run again. Each attempt then
// ends with the word stopped; an attempt of another run is left running.
func TestAStopRunStopsEveryJobOfTheRunAndWaitsForAllTheirPods(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := start(t, jobs)
	for i, att := range []string{"a-1", "a-2", "a-3"} {
		require.NoError(t, r.owner.Take(context.Background(), runOf(uint64(i+1), "r-1", att, "job-"+att)))
		r.next(t)
	}
	require.NoError(t, r.owner.Take(context.Background(), runOf(4, "r-2", "b-1", "job-b-1")))
	r.next(t)
	for _, name := range []string{"job-a-1", "job-a-2", "job-a-3", "job-b-1"} {
		jobs.setQuietly(name, running(time.Now()))
	}

	require.NoError(t, r.owner.Take(context.Background(), stopRun(5, "r-1", "a-1", "a-2")))
	require.NoError(t, r.owner.Take(context.Background(), run(6, "c-1", "job-c-1")))

	require.Eventually(t, func() bool {
		return jobs.job("job-a-1").deletes >= 1 && jobs.job("job-a-2").deletes >= 1 && jobs.job("job-a-3").deletes >= 1
	}, 5*time.Second, 5*time.Millisecond, "every Job of the run is deleted before any pod is gone")
	assert.Zero(t, jobs.job("job-b-1").deletes, "a Job of another run is not stopped")
	time.Sleep(100 * time.Millisecond)
	jobs.mu.Lock()
	assert.Equal(t, 4, jobs.creates, "the Run after the StopRun waits while the run's pods terminate")
	jobs.mu.Unlock()
	assert.Equal(t, uint64(4), r.owner.DoneUpTo(), "the StopRun is not done while a pod of the run may run")

	jobs.set("job-a-1", stoppedPods(), "")
	jobs.set("job-a-2", stoppedPods(), "")
	time.Sleep(100 * time.Millisecond)
	jobs.mu.Lock()
	assert.Equal(t, 4, jobs.creates, "one pod of the run still terminates")
	jobs.mu.Unlock()
	jobs.set("job-a-3", stoppedPods(), "")

	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 5 },
		5*time.Second, 5*time.Millisecond, "the Run is acted on once every pod of the run is gone")
	got := map[string]pkgmodel.WorkerEnding{}
	for len(got) < 3 {
		rec := r.nextExit(t)
		got[rec.Attempt] = rec.Ending
	}
	assert.Equal(t, map[string]pkgmodel.WorkerEnding{"a-1": pkgmodel.WorkerEndingStopped,
		"a-2": pkgmodel.WorkerEndingStopped, "a-3": pkgmodel.WorkerEndingStopped}, got)
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 6 }, 5*time.Second, 5*time.Millisecond)
}

// Once a StopRun reached the worker, a later Run of the same run is refused
// with run_fenced and creates no Job.
func TestARunOfAStoppedRunIsRefusedRunFenced(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), stopRun(1, "r-1")))
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 1 }, 5*time.Second, 5*time.Millisecond)

	require.NoError(t, r.owner.Take(context.Background(), runOf(2, "r-1", "a-1", "job-a-1")))

	rec := r.nextExit(t)
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalRunFenced, rec.Refusal)
	assert.Equal(t, uint64(2), rec.Intent)
	jobs.mu.Lock()
	assert.Zero(t, jobs.creates, "a Run of a stopped run creates no Job")
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), runOf(3, "r-2", "b-1", "job-b-1")))
	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.creates == 1 },
		5*time.Second, 5*time.Millisecond, "a Run of another run still starts")
}

// A container that exited on its own before the StopRun reached the worker
// keeps its own result, a failure here: the worker sees the exit and its stop
// in its own cluster, in order, and deletes nothing of that attempt.
func TestAStopRunKeepsTheResultAContainerReachedFirst(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), runOf(1, "r-1", "a-1", "job-a-1")))
	r.next(t)
	// The main container failed, and Kubernetes has not marked the Job failed
	// yet: the attempt reached its own end, though the Job has not caught up.
	at := time.Now()
	jobs.setQuietly("job-a-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Running",
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: 2, FinishedAt: &at}}}})

	require.NoError(t, r.owner.Take(context.Background(), stopRun(2, "r-1", "a-1")))
	time.Sleep(100 * time.Millisecond)
	assert.Zero(t, jobs.job("job-a-1").deletes, "the Job of an attempt that reached its own end is not deleted")
	assert.Equal(t, uint64(1), r.owner.DoneUpTo(), "the StopRun waits until no pod of the attempt can run")

	jobs.set("job-a-1", ended(2), "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending, "the attempt keeps the failure its container reached")
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 2 }, 5*time.Second, 5*time.Millisecond)
}

// A StopRun that names an attempt the worker holds neither a Job nor an exit
// record of answers it with the ending unknown_attempt, and the worker's
// "done up to" stays below the StopRun until execution-controller stored
// every such record. A record carries the StopRun's number as its "done up
// to" only once it is the last of them left to store, so a worker that
// restarts before storing the others is sent the StopRun again.
func TestAStopRunAnswersANamedAttemptTheWorkerHoldsNothingOf(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)

	require.NoError(t, r.owner.Take(context.Background(), stopRun(3, "r-1", "a-1", "a-2")))

	got := map[string]attempt.Record{}
	for len(got) < 2 {
		rec := r.nextExit(t).Record
		got[rec.Attempt] = rec
	}
	for _, att := range []string{"a-1", "a-2"} {
		assert.Equal(t, pkgmodel.WorkerEndingUnknownAttempt, got[att].Ending, att)
		assert.Equal(t, uint64(3), got[att].Intent, att)
		assert.Equal(t, uint64(2), got[att].DoneUpTo, "%s: another record of the StopRun waits to be stored", att)
	}
	assert.Equal(t, uint64(2), r.owner.DoneUpTo())

	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: got["a-1"].Digest})
	assert.Equal(t, uint64(2), r.owner.DoneUpTo(), "one record of the StopRun still waits to be stored")
	snapshot := exitsOf(r.owner.Snapshot())
	require.Len(t, snapshot, 1)
	assert.Equal(t, "a-2", snapshot[0].Attempt)
	assert.Equal(t, uint64(3), snapshot[0].DoneUpTo, "the last record of the StopRun carries it")
	r.owner.Stored(protocol.ExitStored{Attempt: "a-2", Digest: snapshot[0].Digest})
	assert.Equal(t, uint64(3), r.owner.DoneUpTo())
}

// A Run that reaches the worker after its start-by time, by the worker's own
// clock, is refused with start_by_passed and creates no Job, so no Job of an
// attempt ever starts after its start-by time. A Run of an attempt whose Job
// the worker already follows (sent again after a reconnect) is reported
// accepted, whatever its start-by time.
func TestARunPastItsStartByIsRefused(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	late := run(1, "a-1", "job-1")
	late.Run.StartBy = time.Now().Add(-time.Second)

	require.NoError(t, r.owner.Take(context.Background(), late))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalStartByPassed, rec.Refusal)
	jobs.mu.Lock()
	assert.Zero(t, jobs.creates, "no Job is created after the start-by time")
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	r.next(t)
	again := run(3, "a-2", "job-2")
	again.Run.StartBy = time.Now().Add(-time.Second)
	require.NoError(t, r.owner.Take(context.Background(), again))
	p := r.next(t).Progress
	require.NotNil(t, p, "the followed attempt is reported, not refused")
	assert.Equal(t, uint64(3), p.AcceptedIntent, "the Run acted on")
}

// While the worker's clock is more than 10 seconds off the database's, it
// cannot judge a start-by time: a Run is refused with clock_off, naming the
// offset, and no Job is created. 5 seconds off, the Run starts.
func TestARunIsRefusedWhileTheClockIsOff(t *testing.T) {
	var gauge clock.Gauge
	gauge.Note(clockAhead(15 * time.Second))
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(&gauge))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalClockOff, rec.Refusal)
	assert.Equal(t, "worker not ready: its clock is 15s ahead of continuo's database clock, more than 10s off", rec.PlatformText)
	jobs.mu.Lock()
	assert.Zero(t, jobs.creates, "no Job is created while the clock is off")
	jobs.mu.Unlock()

	gauge.Note(clockAhead(5 * time.Second))
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	p := r.next(t).Progress
	require.NotNil(t, p, "5 seconds off, the Run starts")
	assert.Equal(t, uint64(2), p.AcceptedIntent)
}

// A Run of an attempt whose Job the worker already follows is reported
// accepted again, even while the clock is off: its Job exists.
func TestARunOfAFollowedAttemptIsAcceptedWhileTheClockIsOff(t *testing.T) {
	var gauge clock.Gauge
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(&gauge))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)

	gauge.Note(clockAhead(-20 * time.Second))
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-1", "job-1")))

	p := r.next(t).Progress
	require.NotNil(t, p, "the followed attempt is reported, not refused")
	assert.Equal(t, uint64(2), p.AcceptedIntent)
}

// No creation try starts after the Run's start-by time: a retry that would
// come after it is not made, and the Run is refused with start_by_passed.
func TestACreateRetryAfterTheStartByIsNotMade(t *testing.T) {
	jobs := newFakeJobs()
	jobs.createErr = errors.New("the API server refused the Job")
	r := startWith(t, jobs, attempts.Config{CreateBackoff: 3 * time.Second})
	soon := run(1, "a-1", "job-1")
	soon.Run.StartBy = time.Now().Add(2 * time.Second)

	require.NoError(t, r.owner.Take(context.Background(), soon))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalStartByPassed, rec.Refusal)
	jobs.mu.Lock()
	assert.Equal(t, 1, jobs.creates, "the second try would come after the start-by time")
	jobs.mu.Unlock()
}

// A creation try that started before the Run's start-by time and ends after
// it is not cut: the Job it created is accepted.
func TestACreateTryUnderWayAtTheStartByIsAccepted(t *testing.T) {
	jobs := newFakeJobs()
	jobs.createDelay = 3 * time.Second
	r := start(t, jobs)
	soon := run(1, "a-1", "job-1")
	soon.Run.StartBy = time.Now().Add(2 * time.Second)

	require.NoError(t, r.owner.Take(context.Background(), soon))

	p := r.next(t).Progress
	require.NotNil(t, p, "the Job the try created is accepted")
	assert.Equal(t, uint64(1), p.AcceptedIntent)
}

// A try that failed though Kubernetes saved the Job (its answer came too
// late) leaves a Job of the attempt: once the start-by time passes, the
// worker adopts that Job instead of refusing the Run beside it.
func TestAJobAFailedTrySavedIsAdoptedAfterTheStartBy(t *testing.T) {
	jobs := newFakeJobs()
	jobs.createErr = errors.New("the API server timed out")
	jobs.savedButErr = true
	r := startWith(t, jobs, attempts.Config{CreateBackoff: 3 * time.Second})
	soon := run(1, "a-1", "job-1")
	soon.Run.StartBy = time.Now().Add(2 * time.Second)

	require.NoError(t, r.owner.Take(context.Background(), soon))

	p := r.next(t).Progress
	require.NotNil(t, p, "the saved Job is adopted, not refused")
	assert.Equal(t, uint64(1), p.AcceptedIntent)
	jobs.mu.Lock()
	assert.Equal(t, 1, jobs.creates, "no try starts after the start-by time")
	jobs.mu.Unlock()
}
