//go:build integration

package handlers_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// handed stores attempt 0 of a new task of the run, handed to the worker
// with its Run intent, numbered when sent is true.
func (f *fenceFlow) handed(sent bool) *model.Deployment {
	f.t.Helper()
	ctx := context.Background()
	d := model.NewDeployment(f.command(0), nil, f.now.Add(-time.Minute))
	d.RecordReport(d.ReportOf(pkgmodel.AttemptStatusQueued, ""))
	added, err := f.repo.AddAttempt(ctx, d)
	require.NoError(f.t, err)
	require.True(f.t, added)
	require.NoError(f.t, d.Reserve())
	require.NoError(f.t, d.AssignToWorker("worker", f.now.Add(15*time.Minute)))
	require.NoError(f.t, f.repo.Save(ctx, d))
	id := workerconn.Identity{TenantID: "default", WorkerID: "worker"}
	require.NoError(f.t, postgres.NewWorkerIntentRepository(f.db).AddRun(ctx, workerconn.RunIntent{Identity: id,
		Attempt: d.ID(), StartBy: *d.StartBy(), Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName()}}}))
	if sent {
		lease, _, err := postgres.NewWorkerConnectionRepository(f.db).Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-1"}, time.Minute)
		require.NoError(f.t, err)
		_, err = postgres.NewWorkerIntentSender(f.db).NumberAndList(ctx, "ec-1", lease, 0)
		require.NoError(f.t, err)
	}
	return d
}

// A cancel withdraws the Run of an attempt handed to the worker that was
// never sent: no Job of it can exist, so the attempt ends stopped at once,
// and its Run is never sent. A Run already sent stays: the attempt moves to
// terminating and its Job is returned for deletion, as for an attempt
// execution-controller started itself.
func TestRunCancelled_WithdrawsAnUnsentRunAndStopsItsAttempt(t *testing.T) {
	f := newFenceFlow(t)
	sent := f.handed(true)
	unsent := f.handed(false)

	names := f.cancel(f.handler(noJobs{}), f.event())

	got := f.reload(unsent.Command().TaskID, 0)
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reps := f.reports(unsent.Command().TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
	var because *string
	require.NoError(t, f.db.Get(&because, `SELECT withdrawn_because FROM worker_intents WHERE deployment_id = $1`, unsent.ID()))
	require.NotNil(t, because)
	assert.Equal(t, "run_cancelled", *because)

	assert.Equal(t, model.StatusTerminating, f.reload(sent.Command().TaskID, 0).Status())
	assert.Equal(t, []string{sent.JobName()}, names)
	assert.Equal(t, 1, f.metrics.stopped)
}
