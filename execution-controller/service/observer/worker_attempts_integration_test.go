//go:build integration

package observer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// handedToWorker stores an attempt the worker runs, whose Job it created at
// deployedAt.
func (h *harness) handedToWorker(t *testing.T, deployedAt time.Time) *model.Deployment {
	t.Helper()
	dep := h.startedWith(t, 0, deployedAt, func(*command.DeployTask) {})
	// startedWith marked the Job started by execution-controller; this one is
	// handed to the worker instead.
	d := model.NewDeployment(dep.Command(), nil, deployedAt)
	_, err := h.db.Exec(`DELETE FROM deployments WHERE id = $1`, dep.ID())
	require.NoError(t, err)
	require.NoError(t, h.repo.Add(context.Background(), d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", deployedAt.Add(15*time.Minute)))
	d.MarkAccepted(deployedAt)
	require.NoError(t, h.repo.Save(context.Background(), d))
	return d
}

// An attempt the worker runs is the worker's to follow: execution-controller's
// own watch never queues its Job, and processing its name changes nothing,
// whatever Kubernetes shows of it.
func TestAnAttemptTheWorkerRunsIsLeftToTheWorker(t *testing.T) {
	h := newHarness(t)
	d := h.handedToWorker(t, h.now.Add(-time.Hour))
	require.NoError(t, h.o.Resync(context.Background()))
	assert.NotContains(t, h.q.added, d.JobName(), "the started attempts listed for the watch leave the worker's out")

	h.cache.obs = map[string]model.JobObservation{d.JobName(): {JobPresent: true, JobFailed: true,
		Pods: []model.PodObservation{endedPod(model.PodFailed, h.now.Add(-time.Hour), h.now, 1, "Error")}}}

	require.NoError(t, h.o.Process(context.Background(), d.JobName()))
	assert.Empty(t, h.reports(t), "nothing is reported")
	assert.Empty(t, h.term.deleted, "nothing is deleted")
	assert.Equal(t, model.StatusStarting, h.reload(t, d.JobName()).Status())
}

// A worker's attempt asked to stop has its Job deleted at every pass of the
// observer, until its exit record settles it: a Job the worker created after
// the first deletion, or one a failed deletion left, is deleted later.
func TestAStoppedWorkerAttemptHasItsJobDeletedUntilItEnds(t *testing.T) {
	h := newHarness(t)
	d := h.handedToWorker(t, h.now.Add(-time.Minute))
	_, err := d.Stop(h.now)
	require.NoError(t, err)
	require.NoError(t, h.repo.Save(context.Background(), d))

	require.NoError(t, h.o.Resync(context.Background()))
	assert.Contains(t, h.q.added, d.JobName(), "the resync queues a stopped worker attempt")
	require.NoError(t, h.o.Process(context.Background(), d.JobName()))
	require.NoError(t, h.o.Process(context.Background(), d.JobName()))
	assert.Equal(t, []string{d.JobName(), d.JobName()}, h.term.deleted, "deleted at every pass")
	assert.Equal(t, model.StatusTerminating, h.reload(t, d.JobName()).Status(), "the worker's exit record settles it")
	assert.Empty(t, h.reports(t))

	h.term.err = errors.New("the API server is down")
	assert.Error(t, h.o.Process(context.Background(), d.JobName()), "a failed deletion is retried")
}

// A Run sent but not yet accepted when its run was cancelled has no Job
// recorded: its Job, which the worker may still create, is deleted at every
// pass too.
func TestAStoppedWorkerAttemptNotYetAcceptedHasItsJobDeleted(t *testing.T) {
	h := newHarness(t)
	dep := h.startedWith(t, 0, h.now, func(*command.DeployTask) {})
	d := model.NewDeployment(dep.Command(), nil, h.now)
	_, err := h.db.Exec(`DELETE FROM deployments WHERE id = $1`, dep.ID())
	require.NoError(t, err)
	require.NoError(t, h.repo.Add(context.Background(), d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", h.now.Add(15*time.Minute)))
	_, err = d.Stop(h.now)
	require.NoError(t, err)
	require.NoError(t, h.repo.Save(context.Background(), d))

	require.NoError(t, h.o.Resync(context.Background()))
	require.NoError(t, h.o.Process(context.Background(), d.JobName()))
	assert.Equal(t, []string{d.JobName()}, h.term.deleted)
}

// A name an older attempt's Job holds, which a worker's attempt also names,
// stays the older attempt's: the observer keeps following that Job and
// never deletes it for the worker's attempt.
func TestANameSharedWithARunningJobStaysThatJobs(t *testing.T) {
	h := newHarness(t)
	older := h.started(t, 0, h.now.Add(-time.Hour))
	d := model.NewDeployment(older.Command(), nil, h.now)
	cmd := d.Command()
	cmd.TaskID, cmd.Attempt = uuid.NewString(), 1
	d = model.NewDeployment(cmd, nil, h.now)
	require.NoError(t, h.repo.Add(context.Background(), d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", h.now.Add(15*time.Minute)))
	_, err := d.Stop(h.now)
	require.NoError(t, err)
	require.NoError(t, h.repo.Save(context.Background(), d))
	h.cache.obs = map[string]model.JobObservation{older.JobName(): {JobPresent: true,
		JobTaskID: older.Command().TaskID, JobAttempt: "0", Pods: []model.PodObservation{runningPod(h.now.Add(-time.Minute))}}}

	require.NoError(t, h.o.Process(context.Background(), older.JobName()))

	assert.Empty(t, h.term.deleted, "the running Job is the older attempt's")
	assert.Equal(t, model.StatusRunning, h.reload(t, older.JobName()).Status(), "the older attempt is still followed")
}
