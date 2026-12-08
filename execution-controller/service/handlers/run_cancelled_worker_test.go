//go:build integration

package handlers_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/lib/pq"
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

// registerWorker gives the tenant its worker, connected through ec-1.
func (f *fenceFlow) registerWorker() {
	f.t.Helper()
	_, _, err := postgres.NewWorkerConnectionRepository(f.db).Take(context.Background(),
		workerconn.Taking{Identity: workerconn.Identity{TenantID: "default", WorkerID: "worker"}, Instance: "ec-1"}, time.Minute)
	require.NoError(f.t, err)
}

// stopRunOf reads the StopRun the cancel wrote for the worker: the run it
// names and its attempts, found false when there is none.
func (f *fenceFlow) stopRunOf() (attempts []string, found bool) {
	f.t.Helper()
	var rows []struct {
		Attempts pq.StringArray `db:"attempts"`
	}
	require.NoError(f.t, f.db.Select(&rows, `SELECT attempts::text[] AS attempts FROM worker_intents
		WHERE kind = 'stop_run' AND run_id = $1 AND tenant_id = 'default' AND worker_id = 'worker'`, f.runID))
	require.LessOrEqual(f.t, len(rows), 1, "a worker has one StopRun of a run")
	if len(rows) == 0 {
		return nil, false
	}
	return rows[0].Attempts, true
}

// A cancel withdraws the Run of an attempt handed to the worker that was
// never sent: no Job of it can exist, so the attempt ends stopped at once,
// and its Run is never sent. An attempt whose Run was sent moves to
// terminating and is named in the one StopRun the cancel writes for the
// worker; execution-controller deletes no Job of the worker itself.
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
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonRunCancelled), *because)

	assert.Equal(t, model.StatusTerminating, f.reload(sent.Command().TaskID, 0).Status())
	assert.Empty(t, names, "no Job of the worker is deleted by execution-controller")
	attempts, found := f.stopRunOf()
	require.True(t, found, "the cancel writes a StopRun of the run for the worker")
	assert.Equal(t, []string{sent.ID().String()}, attempts, "the StopRun names the attempt whose Run was sent")
	assert.Equal(t, 1, f.metrics.stopped)
	assert.Equal(t, 1, f.notified.count(), "every instance is told of the StopRun once the cancel commits")
}

// A running attempt of the worker, and one already terminating, are named in
// the StopRun; a cancel repeated by run-controller adds nothing new and keeps
// one StopRun. A cancel of a run with no attempt on the worker writes none.
func TestRunCancelled_NamesEveryOpenAttemptOfTheWorkerInOneStopRun(t *testing.T) {
	f := newFenceFlow(t)
	first := f.handed(true)
	second := f.handed(true)
	second.MarkAccepted(f.now)
	_, err := second.MarkRunning()
	require.NoError(t, err)
	require.NoError(t, f.repo.Save(context.Background(), second))

	f.cancel(f.handler(noJobs{}), f.event())
	f.cancel(f.handler(noJobs{}), f.event())

	attempts, found := f.stopRunOf()
	require.True(t, found)
	assert.ElementsMatch(t, []string{first.ID().String(), second.ID().String()}, attempts)
	assert.Equal(t, model.StatusTerminating, f.reload(second.Command().TaskID, 0).Status())

	f.runID = uuid.New()
	f.cancel(f.handler(noJobs{}), f.event())
	_, found = f.stopRunOf()
	assert.False(t, found, "a run with no attempt on the worker gets no StopRun")
}

// An attempt the cancel names that execution-controller holds no record of,
// and of which its own cluster shows nothing, is stored stopped and reported
// stopped; the tenant's worker still gets a StopRun of the run, naming no
// attempt, so any Job of the run the worker holds is deleted.
func TestRunCancelled_ANamedAttemptWithNoRecordStillSendsTheWorkerAStopRun(t *testing.T) {
	f := newFenceFlow(t)
	f.registerWorker()
	cmd := f.command(0)

	f.cancel(f.handler(noJobs{}), f.event(events.AttemptRef{TaskID: cmd.TaskID, Attempt: 0, JobName: cmd.JobName}))

	got := f.reload(cmd.TaskID, 0)
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reps := f.reports(cmd.TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
	attempts, found := f.stopRunOf()
	require.True(t, found, "the worker is asked to stop the run's Jobs")
	assert.Empty(t, attempts)
}

// A cancel that names an attempt with no record still sends the worker a
// StopRun of the run when its other attempts on the worker were all named by
// a StopRun sent before: the run's Jobs are stopped again.
func TestRunCancelled_ARunWideStopRunIsWrittenBesideSentAttempts(t *testing.T) {
	f := newFenceFlow(t)
	sent := f.handed(true)
	f.cancel(f.handler(noJobs{}), f.event())
	lease, _, err := postgres.NewWorkerConnectionRepository(f.db).Take(context.Background(),
		workerconn.Taking{Identity: workerconn.Identity{TenantID: "default", WorkerID: "worker"}, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	_, err = postgres.NewWorkerIntentSender(f.db).NumberAndList(context.Background(), "ec-1", lease, 0)
	require.NoError(t, err)
	lost := f.command(0)

	f.cancel(f.handler(noJobs{}), f.event(events.AttemptRef{TaskID: lost.TaskID, Attempt: 0, JobName: lost.JobName}))

	var unsent []string
	require.NoError(t, f.db.Select(&unsent, `SELECT coalesce(array_to_string(attempts, ','), '') FROM worker_intents
		WHERE kind = 'stop_run' AND run_id = $1 AND number IS NULL`, f.runID))
	require.Len(t, unsent, 1, "a StopRun naming no attempt is written for the lost attempt")
	assert.Empty(t, unsent[0], "the attempt the sent StopRun named is not named again")
	assert.Equal(t, model.StatusTerminating, f.reload(sent.Command().TaskID, 0).Status())
}
