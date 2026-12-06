//go:build integration

package observer

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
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
