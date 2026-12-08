//go:build integration

package observer

import (
	"context"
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

// A worker's attempt asked to stop is the worker's to stop, through the
// StopRun the cancel wrote: the resync never queues it, and processing its
// name deletes no Job, whether the worker accepted its Run or not.
func TestAStoppedWorkerAttemptIsLeftToTheWorker(t *testing.T) {
	h := newHarness(t)
	accepted := h.handedToWorker(t, h.now.Add(-time.Minute))
	_, err := accepted.Stop(h.now)
	require.NoError(t, err)
	require.NoError(t, h.repo.Save(context.Background(), accepted))

	require.NoError(t, h.o.Resync(context.Background()))
	assert.NotContains(t, h.q.added, accepted.JobName(), "the resync leaves a stopped worker attempt out")
	require.NoError(t, h.o.Process(context.Background(), accepted.JobName()))
	assert.Empty(t, h.term.deleted, "execution-controller deletes no Job of the worker")
	assert.Equal(t, model.StatusTerminating, h.reload(t, accepted.JobName()).Status(), "the worker's exit record settles it")
	assert.Empty(t, h.reports(t))

	dep := h.startedWith(t, 0, h.now, func(*command.DeployTask) {})
	sent := model.NewDeployment(dep.Command(), nil, h.now)
	_, err = h.db.Exec(`DELETE FROM deployments WHERE id = $1`, dep.ID())
	require.NoError(t, err)
	require.NoError(t, h.repo.Add(context.Background(), sent))
	require.NoError(t, sent.Reserve())
	require.NoError(t, sent.AssignToWorker("worker", h.now.Add(15*time.Minute)))
	_, err = sent.Stop(h.now)
	require.NoError(t, err)
	require.NoError(t, h.repo.Save(context.Background(), sent))

	require.NoError(t, h.o.Process(context.Background(), sent.JobName()))
	assert.Empty(t, h.term.deleted, "nor of an attempt whose Run the worker has not accepted")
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
