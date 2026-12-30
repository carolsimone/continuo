package attempts_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/jobstest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeJobs keeps the read contract of ports.Jobs that the Kubernetes adapter
// keeps against a real API server (k8sjobs.TestTheAdapterKeepsTheReadContract).
func TestFakeJobsKeepsTheReadContract(t *testing.T) {
	jobstest.RunReadContract(t, func(*testing.T) jobstest.Cluster { return newLimitedJobs() })
}

// waitingOn is what a Job shows while its pod's main container waits, for
// waiting.
func waitingOn(waiting string) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		Main: attempt.Container{Name: "dbt-job", WaitingReason: waiting, WaitingMessage: "pulling"}}}}
}

// jobOne is the Job job-1 of attempt a-1, created at createdAt with a start
// timeout of 15 minutes and a deadline of 75, whose watch's copy shows copied
// and whose live read shows live.
func jobOne(createdAt time.Time, copied, live attempt.Observation) *fakeJob {
	return &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: createdAt,
		Limits: attempt.Limits{Start: 15 * time.Minute, Deadline: 75 * time.Minute}, StopOnStartError: true}, live: live, copied: copied}
}

// followed returns a fake cluster holding jobOne, created age ago, and the
// owner that follows it.
func followed(t *testing.T, age time.Duration, copied, live attempt.Observation) rig {
	t.Helper()
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = jobOne(time.Now().Add(-age), copied, live)
	return start(t, jobs)
}

// The worker deletes a Job to end its attempt only on what a live read
// shows: while the watch's copy still shows a start error, no container
// started past the start timeout, or the Job running past its deadline, a
// live read that shows the attempt started, or ended on its own, keeps the
// Job, and the attempt's own end stands.
func TestTheWorkerReadsTheJobLiveBeforeItDeletesIt(t *testing.T) {
	at := time.Now()
	for name, c := range map[string]struct {
		age          time.Duration
		copied, live attempt.Observation
	}{
		"a start error the kubelet got past":           {age: time.Minute, copied: waitingOn("ErrImagePull"), live: running(at)},
		"a container started within the start timeout": {age: 20 * time.Minute, copied: waitingOn("ContainerCreating"), live: running(at)},
		"an attempt that ended before its deadline":    {age: 2 * time.Hour, copied: running(at), live: ended(0)},
	} {
		t.Run(name, func(t *testing.T) {
			r := followed(t, c.age, c.copied, c.live)
			m := r.next(t)
			require.NotNil(t, m.Progress, "the live read shows the main container started: %+v", m)
			require.NotNil(t, m.Progress.Running)

			if c.live.Ended() {
				rec := r.nextExit(t)
				assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending, "the attempt's own end stands")
				assert.True(t, rec.JobSucceeded)
			} else {
				time.Sleep(100 * time.Millisecond)
			}
			job := r.jobs.job("job-1")
			assert.False(t, job.deleted, "the Job is not deleted")
			assert.Nil(t, job.held.Judged, "no judgement is noted on the Job")
		})
	}
}

// A check judges the attempt at one time, so it ends the attempt only on a
// live read: while the copy shows no container started and the start timeout
// passes during the check, the live read, which shows the container started,
// decides, and the Job stands. The clock here reads 30 seconds before the
// start timeout the first time, and 30 seconds past it from then on.
func TestACheckJudgesAtOneTime(t *testing.T) {
	created := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	read := false
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		if !read {
			read = true
			return created.Add(14*time.Minute + 30*time.Second)
		}
		return created.Add(15*time.Minute + 30*time.Second)
	}
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = jobOne(created, waitingOn("ContainerCreating"), running(time.Now()))
	// Cleanup and Resend wait an hour, so the first check is the first to
	// read the clock.
	r := startWith(t, jobs, attempts.Config{Cleanup: time.Hour, Resend: time.Hour}, attempts.WithNow(now))

	named := r.next(t)
	require.NotNil(t, named.Progress, "the first check names the pod that waits: %+v", named)
	require.Nil(t, named.Progress.Running)
	m := r.next(t)
	require.NotNil(t, m.Progress, "the live read shows the main container started: %+v", m)
	require.NotNil(t, m.Progress.Running)
	job := r.jobs.job("job-1")
	assert.False(t, job.deleted, "the Job is not deleted on the copy alone")
	assert.Nil(t, job.held.Judged, "no judgement is noted on the Job")
}

// A container the worker saw start keeps the attempt from ending
// start_timeout once its pods are gone: Kubernetes deletes the pods of a Job
// at its deadline before it marks the Job failed, and the attempt ends with
// the Job's own end, deadline_exceeded, not with a start it was seen to make.
func TestAnAttemptSeenStartedIsNotJudgedUnstartedWhenItsPodsAreGone(t *testing.T) {
	at := time.Now()
	r := followed(t, 20*time.Minute, running(at), running(at))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the worker reports the main container's start: %+v", m)
	require.NotNil(t, m.Progress.Running)

	podsGone := attempt.Observation{JobPresent: true}
	r.jobs.set("job-1", podsGone, "")
	time.Sleep(100 * time.Millisecond)
	job := r.jobs.job("job-1")
	assert.False(t, job.deleted, "the Job is not deleted")
	assert.Nil(t, job.held.Judged, "no judgement is noted on the Job")

	r.jobs.set("job-1", attempt.Observation{JobPresent: true, JobFailed: true, JobFailureReason: "DeadlineExceeded"}, "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingDeadlineExceeded, rec.Ending, "the Job's own end stands")
}

// Kubernetes deletes the pod of a Job at its deadline before it marks the Job
// failed, so the read that shows the attempt ended shows no pod. The exit
// record then holds the main container as an earlier read showed it ended, and
// no container when none did, as when the worker was restarted in between, or when
// Kubernetes lost the container and gives its end no time: an end nobody saw is not told. The container's end does not change the word the
// attempt ended with: the Job's deadline stands, and so does a Job someone deleted,
// whose text does not say that nobody saw the end.
func TestTheRecordOfAnAttemptWhosePodIsGoneHoldsTheEndAReadShowed(t *testing.T) {
	started := time.Date(2026, 12, 26, 10, 2, 9, 0, time.UTC)
	finished := started.Add(75 * time.Minute)
	runs := running(started)
	pastDeadline := attempt.Observation{JobPresent: true, JobFailed: true, JobFailureReason: "DeadlineExceeded"}
	exited := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed, Deleting: true,
		Main: attempt.Container{Name: "dbt-job", StartedAt: &started, Terminated: true, ExitCode: 143, Reason: "Error",
			Message: "stopped by a signal", FinishedAt: &finished}}}}
	lost := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed, Deleting: true,
		Main: attempt.Container{Name: "dbt-job", Terminated: true, ExitCode: 137, Reason: "ContainerStatusUnknown",
			Message: "The container could not be located when the pod was terminated"}}}}
	seen := []attempt.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 143, Reason: "Error", Message: "stopped by a signal",
		StartedAt: &started, FinishedAt: &finished}}
	for name, c := range map[string]struct {
		shown, end attempt.Observation
		ending     pkgmodel.WorkerEnding
		text       string
		want       []attempt.ContainerEnd
	}{
		"a read showed the end before the Job failed at its deadline": {exited, pastDeadline, pkgmodel.WorkerEndingDeadlineExceeded, "", seen},
		"a read showed the end before someone deleted the Job": {exited, attempt.Observation{}, pkgmodel.WorkerEndingVanished,
			"the Job is gone from Kubernetes: someone other than the worker deleted it before the worker recorded how the attempt ended", seen},
		"no read showed the end before the Job failed at its deadline":        {runs, pastDeadline, pkgmodel.WorkerEndingDeadlineExceeded, "", nil},
		"Kubernetes lost the container before the Job failed at its deadline": {lost, pastDeadline, pkgmodel.WorkerEndingDeadlineExceeded, "", nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := followed(t, 20*time.Minute, runs, runs)
			require.NotNil(t, r.next(t).Progress, "the worker reports the main container's start")
			r.jobs.set("job-1", c.shown, "")
			require.Eventually(t, func() bool {
				read, _ := r.live.state("a-1")
				return len(read.Pods) == 1 && read.Pods[0].Main.Terminated == c.shown.Pods[0].Main.Terminated
			}, 5*time.Second, time.Millisecond, "the worker read the Job")

			r.jobs.set("job-1", c.end, "")

			rec := r.nextExit(t)
			assert.Equal(t, c.ending, rec.Ending)
			assert.Equal(t, c.text, rec.PlatformText)
			assert.Equal(t, c.want, rec.Containers)
		})
	}
}

// A Job past its deadline whose pod Kubernetes is stopping is left to
// Kubernetes: the pod has its stop grace to exit, so 45 seconds past the
// deadline the worker neither judges nor deletes the Job, and the attempt
// ends with the Job's own end, its Job kept for the debugging window.
func TestAJobWhosePodKubernetesIsStoppingIsNotDeletedWithinThePodsStopGrace(t *testing.T) {
	at := time.Now()
	stopping := running(at)
	stopping.Pods[0].Deleting = true
	r := followed(t, 75*time.Minute+45*time.Second, stopping, stopping)
	m := r.next(t)
	require.NotNil(t, m.Progress, "the worker reports the main container's start: %+v", m)
	require.NotNil(t, m.Progress.Running)

	time.Sleep(100 * time.Millisecond)
	job := r.jobs.job("job-1")
	assert.False(t, job.deleted, "the Job is not deleted while its pod stops")
	assert.Nil(t, job.held.Judged, "no judgement is noted on the Job")

	r.jobs.set("job-1", attempt.Observation{JobPresent: true, JobFailed: true, JobFailureReason: "DeadlineExceeded", Pods: []attempt.Pod{{
		Phase: attempt.PhaseFailed, Main: attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: 143, FinishedAt: &at}}}}, "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingDeadlineExceeded, rec.Ending, "the Job's own end stands")
	assert.False(t, r.jobs.job("job-1").deleted, "the Job is kept for the debugging window")
}

// What the watch's copy shows calls for deleting the Job only when a live
// read shows it too: then the Job is judged, noted and deleted.
func TestTheWorkerDeletesAJobWhenTheLiveReadShowsWhatTheCopyShowed(t *testing.T) {
	r := followed(t, 20*time.Minute, waitingOn("ContainerCreating"), waitingOn("ContainerCreating"))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, rec.Ending)
	job := r.jobs.job("job-1")
	assert.True(t, job.deleted, "the Job is deleted")
	require.NotNil(t, job.held.Judged, "the judgement is noted on the Job")
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, job.held.Judged.Ending)
}

// endedByTheWorker returns the owner of jobOne, 20 minutes past its creation
// with no container started, once the worker judged the attempt and its
// Delete went through: the Job is being deleted, its pod still there.
func endedByTheWorker(t *testing.T) rig {
	t.Helper()
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	jobs.jobs["job-1"] = jobOne(time.Now().Add(-20*time.Minute), waitingOn("ContainerCreating"), waitingOn("ContainerCreating"))
	r := start(t, jobs)
	require.Eventually(t, func() bool { return jobs.job("job-1").live.JobDeleting }, 5*time.Second, 5*time.Millisecond)
	return r
}

// notedAndDeletedOnce waits 100 milliseconds, many checks, and fails unless
// the worker noted its judgement on job-1 once and deleted it once. One note
// and one Delete leave Kubernetes as two would, so it reads how many the fake
// was sent: the requests are what it checks.
func notedAndDeletedOnce(t *testing.T, jobs *fakeJobs) {
	t.Helper()
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, 1, jobs.job("job-1").deletes, "the Job is deleted once")
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	assert.Equal(t, 1, jobs.judges, "the judgement is noted once")
}

// Once the worker's Delete of a Job it judged went through, the Job is not
// noted and deleted again, though an older copy of it, still on its way from
// the watch, shows it standing.
func TestAJudgedJobIsDeletedOnce(t *testing.T) {
	jobs := endedByTheWorker(t).jobs
	jobs.setCopy("job-1", waitingOn("ContainerCreating"))
	notedAndDeletedOnce(t, jobs)
}

// A Stop of an attempt the worker already ended itself, whose Job is being
// deleted, notes and deletes nothing more, and the attempt keeps the word the
// worker judged.
func TestAStopOfAnAttemptTheWorkerEndedDeletesNothingMore(t *testing.T) {
	r := endedByTheWorker(t)
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	notedAndDeletedOnce(t, r.jobs)

	r.jobs.set("job-1", stoppedPods(), "")
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, r.nextExit(t).Ending)
}

// A judged Job whose Delete has not gone through, here one a restarted
// worker finds judged on the Job, is deleted only on a live read: while the
// copy still shows its pod running, a live read that shows the pod finished
// keeps the Job, and the attempt ends with the word the worker judged.
func TestAJudgedJobIsDeletedAgainOnlyOnALiveRead(t *testing.T) {
	jobs := newFakeJobs()
	judged := attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: "execution-controller asked the worker to stop the attempt"}
	job := jobOne(time.Now(), running(time.Now()), ended(0))
	job.held.Judged = &judged
	jobs.jobs["job-1"] = job
	r := start(t, jobs)

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending, "the judgement stands")
	assert.False(t, jobs.job("job-1").deleted, "the Job of a pod that finished is not deleted")
	assert.NotEmpty(t, rec.Containers, "the record carries the pod's containers")
}

// A Stop whose note failed tries the note and the Delete again at each poll
// of its wait, and only on a live read: one that shows the pod running
// deletes the Job, and one that shows the pod finished, while the copy still
// shows it running, keeps the Job, and the attempt ends with the word the
// worker judged and the pod's containers.
func TestAStopsWaitDeletesAgainOnlyOnALiveRead(t *testing.T) {
	for name, finished := range map[string]bool{"the pod still runs": false, "the pod finished": true} {
		t.Run(name, func(t *testing.T) {
			jobs := newFakeJobs()
			jobs.judgeErr = errors.New("Kubernetes refused the note")
			// The wait reads every 200 milliseconds, so the test changes the
			// Job and lets the note pass before its first read.
			r := startWith(t, jobs, attempts.Config{Check: time.Hour, StopPoll: 200 * time.Millisecond})
			require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
			r.next(t)
			jobs.setQuietly("job-1", running(time.Now()))

			require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
			require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.judges >= 1 },
				5*time.Second, 5*time.Millisecond)
			if finished {
				jobs.setLive("job-1", ended(0))
			}
			jobs.mu.Lock()
			jobs.judgeErr = nil
			jobs.mu.Unlock()

			if !finished {
				require.Eventually(t, func() bool { return jobs.job("job-1").deleted }, 5*time.Second, 5*time.Millisecond,
					"the Stop's wait notes and deletes the Job again")
				assert.NotNil(t, jobs.job("job-1").held.Judged)
				return
			}
			require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 2 }, 5*time.Second, 5*time.Millisecond,
				"the Stop's wait ends once a live read shows the pod finished")
			assert.False(t, jobs.job("job-1").deleted, "the Job of a pod that finished is not deleted")
			jobs.changes <- "job-1"
			rec := r.nextExit(t)
			assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending, "the judgement stands")
			assert.NotEmpty(t, rec.Containers, "the record carries the pod's containers")
		})
	}
}

// A judged Job whose container already exited is not deleted again: the Job
// ends on its own, and its record keeps the pod's containers with the word
// the worker judged.
func TestAJudgedJobWhoseContainerExitedIsNotDeletedAgain(t *testing.T) {
	jobs := newFakeJobs()
	judged := attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: "execution-controller asked the worker to stop the attempt"}
	exited := ended(1)
	exited.JobFailed = false
	exited.Pods[0].Phase = "Running"
	job := jobOne(time.Now(), running(time.Now()), exited)
	job.held.Judged = &judged
	jobs.jobs["job-1"] = job
	r := start(t, jobs)

	time.Sleep(100 * time.Millisecond)
	assert.False(t, jobs.job("job-1").deleted, "the Job of a container that exited is not deleted")
	failed := ended(1)
	jobs.set("job-1", failed, "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStopped, rec.Ending, "the judgement stands")
	require.NotEmpty(t, rec.Containers)
	assert.Equal(t, int32(1), rec.Containers[len(rec.Containers)-1].ExitCode)
}

// The exit record is built from a live read: when the watch's copy shows the
// Job complete before it shows the Job's pod, the record still carries the
// pod's container and the log it printed.
func TestTheRecordIsBuiltFromALiveRead(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.setLive("job-1", ended(0))
	jobs.mu.Lock()
	jobs.jobs["job-1"].log = "1 of 1 OK created sql table model analytics.fct_orders"
	jobs.mu.Unlock()
	jobs.setCopy("job-1", attempt.Observation{JobPresent: true, JobSucceeded: true})

	rec := r.nextExit(t)
	require.Len(t, rec.Containers, 1, "the record carries the pod's container")
	assert.Equal(t, "dbt-job", rec.Containers[0].Name)
	assert.True(t, rec.Containers[0].Terminated)
	assert.Equal(t, "1 of 1 OK created sql table model analytics.fct_orders", rec.LastLines, "the log the live read names is read")
	assert.NotContains(t, r.files.logs, "a-1", "a succeeded attempt's log goes to no one but the customer's bucket")
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
}

// A Stop decides on a live read whether the attempt keeps its own result:
// while the watch's copy still shows the main container running, a live read
// that shows it exited keeps the Job, and the attempt's record says how it
// ended, not stopped.
func TestAStopDecidesOnALiveRead(t *testing.T) {
	jobs := newFakeJobs()
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	at := time.Now()
	jobs.setQuietly("job-1", running(at))
	exited := running(at)
	exited.Pods[0].Main = attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: 0, FinishedAt: &at}
	jobs.setLive("job-1", exited)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	time.Sleep(100 * time.Millisecond)
	assert.False(t, jobs.job("job-1").deleted, "the Job of an attempt whose container exited is not deleted")
	assert.Nil(t, jobs.job("job-1").held.Judged, "no judgement is noted on the Job")

	jobs.set("job-1", ended(0), "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending, "the attempt keeps its own result")
}

// The wait of a Stop ends on a live read: while the watch's copy shows the
// stopped attempt's pod finished but Kubernetes still runs it, the Run after
// the Stop creates nothing.
func TestAStopsWaitEndsOnALiveRead(t *testing.T) {
	jobs := newFakeJobs()
	jobs.podsOutliveDelete = true
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.set("job-1", running(time.Now()), "")
	r.next(t)

	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-2", "job-2")))
	require.Eventually(t, func() bool { return jobs.job("job-1").live.JobDeleting }, 5*time.Second, 5*time.Millisecond,
		"the stopped attempt's Job is being deleted")
	stillRunning := running(time.Now())
	stillRunning.JobDeleting = true
	jobs.setLive("job-1", stillRunning)
	jobs.setCopy("job-1", stoppedPods())

	time.Sleep(150 * time.Millisecond)
	assert.False(t, jobs.holds("job-2"), "the Run after the Stop creates no Job while Kubernetes still runs the pod")

	jobs.setQuietly("job-1", stoppedPods())
	require.Eventually(t, func() bool { return jobs.holds("job-2") }, 5*time.Second, 5*time.Millisecond,
		"the Run creates its Job once a live read shows the pod finished")
}

// The fake keeps the contract of Adopt the Kubernetes adapter keeps against a
// real API server (adapters/k8sjobs, TestTheAdapterKeepsTheAdoptContract).
func TestFakeJobsKeepsTheAdoptContract(t *testing.T) {
	jobstest.RunAdoptContract(t, func(*testing.T) jobstest.AdoptCluster { return newLimitedJobs() })
}
