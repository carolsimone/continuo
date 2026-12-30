package attempts_test

import (
	"context"
	"errors"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pending is what a pod shows while it cannot pull its image.
func pending() attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		Main: attempt.Container{Name: "dbt-job", WaitingReason: "ErrImagePull", WaitingMessage: "denied"}}}}
}

// The worker notes what it judged on the Job before it deletes the Job, so a
// restarted worker ends the attempt with the same word.
func TestAnAttemptTheWorkerEndsIsJudgedOnItsJobBeforeTheJobIsDeleted(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", pending(), "")

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, rec.Ending)
	job := r.jobs.job("job-1")
	require.NotNil(t, job.held.Judged)
	assert.Equal(t, attempt.Judged{Ending: pkgmodel.WorkerEndingImagePullFailed, Text: "ErrImagePull: denied"}, *job.held.Judged)
	assert.True(t, job.judgedAtDelete, "noted before the Job was deleted")
}

// A judgement that cannot be noted deletes nothing: the attempt is judged
// again at the next check, and its Job is deleted once the note is written.
func TestAJudgementThatCannotBeNotedDeletesNothingUntilItIs(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	jobs.mu.Lock()
	jobs.judgeErr = errors.New("the API server is down")
	jobs.mu.Unlock()
	jobs.set("job-1", pending(), "")

	require.Eventually(t, func() bool { jobs.mu.Lock(); defer jobs.mu.Unlock(); return jobs.judges >= 2 },
		5*time.Second, 5*time.Millisecond, "the note is tried at each check")
	assert.Zero(t, jobs.job("job-1").deletes, "nothing is deleted while the note cannot be written")

	jobs.mu.Lock()
	jobs.judgeErr = nil
	jobs.mu.Unlock()
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, rec.Ending)
	assert.True(t, jobs.job("job-1").judgedAtDelete)
}

// A worker that restarts between noting a judgement and deleting the Job
// deletes it, and ends the attempt with the judged word, not the one the pod's
// remains would give.
func TestARestartedWorkerEndsAJudgedJobWithItsJudgement(t *testing.T) {
	jobs := newFakeJobs()
	judged := attempt.Judged{Ending: pkgmodel.WorkerEndingStartTimeout, Text: "no container started"}
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}, Judged: &judged}, live: attempt.Observation{JobPresent: true}}
	r := start(t, jobs)

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, rec.Ending)
	assert.Equal(t, "no container started", rec.PlatformText)
	assert.Equal(t, 1, jobs.job("job-1").deletes, "the Job is deleted once")
}
