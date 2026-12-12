package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// earlierAttempt is an attempt of status an execution-controller of an earlier
// version started itself: its Job was created at deployed, and no worker
// holds it.
func earlierAttempt(status model.Status, deployed time.Time) *model.Deployment {
	return model.Reconstitute(uuid.New(), nil, deployableCmd(), status, 0, 3, deployed, deployed.Add(-time.Minute), &deployed, nil)
}

// A started attempt an execution-controller of an earlier version ran itself
// is claimed from the tenant's worker: it runs on that worker from now, with
// the claim's moment as its start-by time (that execution-controller created
// its Job before it, and no Run of it is ever written), as an attempt whose
// Claim the worker has not answered yet, so the worker's snapshot cannot lose
// it before the worker adopts its Job; it keeps its status and its Job
// capacity.
func TestDeployment_ClaimOnWorkerHandsAStartedEarlierAttemptToTheWorker(t *testing.T) {
	deployed := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	for _, status := range []model.Status{model.StatusStarting, model.StatusRunning, model.StatusTerminating} {
		d := earlierAttempt(status, deployed)
		require.False(t, d.RunsOnWorker())

		claimedAt := deployed.Add(30 * time.Minute)
		require.NoError(t, d.ClaimOnWorker("worker", claimedAt), status)

		assert.True(t, d.RunsOnWorker(), status)
		assert.Equal(t, "worker", d.WorkerID(), status)
		require.NotNil(t, d.StartBy(), status)
		assert.Equal(t, claimedAt, *d.StartBy(), "no Job of it is created after the claim")
		assert.Nil(t, d.DeployedAt(), "the worker has not adopted its Job yet")
		assert.Equal(t, status, d.Status())
		assert.True(t, d.Status().InFlight(), "it keeps its Job capacity")
		assert.True(t, d.MarkAccepted(deployed.Add(time.Hour)), "the worker's Progress records the adoption")
	}
}

// Only a started attempt no worker holds is claimed: one that awaits its
// launch is handed to the worker by the launch, one a worker holds is that
// worker's, and one that ended awaits nothing.
func TestDeployment_ClaimOnWorkerRefusesAnyOtherAttempt(t *testing.T) {
	now := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	for _, status := range []model.Status{model.StatusPending, model.StatusReserved, model.StatusDone, model.StatusFailed} {
		assert.Error(t, earlierAttempt(status, now).ClaimOnWorker("worker", now), status)
	}
	held := model.NewDeployment(deployableCmd(), nil, now)
	require.NoError(t, held.Reserve())
	require.NoError(t, handToWorker(held, now))
	assert.Error(t, held.ClaimOnWorker("other", now), "an attempt a worker holds")
	assert.Equal(t, "worker", held.WorkerID())
}
