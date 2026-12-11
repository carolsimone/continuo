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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sendIntents numbers every unsent intent of the worker, as the instance
// that holds its lease does when it sends them.
func (f *fenceFlow) sendIntents() {
	f.t.Helper()
	ctx := context.Background()
	lease, _, err := postgres.NewWorkerConnectionRepository(f.db).Take(ctx,
		workerconn.Taking{Identity: workerconn.Identity{TenantID: "default", WorkerID: "worker"}, Instance: "ec-1"}, time.Minute)
	require.NoError(f.t, err)
	_, err = postgres.NewWorkerIntentSender(f.db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(f.t, err)
}

// A cancel of a run with hundreds of attempts settles every one of them in
// one transaction and writes the worker one StopRun, however many of its
// attempts it names: each row waiting for its launch ends stopped, each Run
// not yet sent is withdrawn and its attempt ends stopped, and every attempt
// whose Run was sent, with every named attempt of no record, is named in that
// one StopRun, of which every instance is told once.
func TestRunCancelled_WritesTheWorkerOneStopRunForHundredsOfAttempts(t *testing.T) {
	f := newFenceFlow(t)
	f.registerWorker()
	const perKind = 100
	var waiting, sent, unsent []*model.Deployment
	var lost []events.AttemptRef
	for i := range 2 * perKind {
		status := model.StatusPending
		if i%2 == 1 {
			status = model.StatusReserved
		}
		waiting = append(waiting, f.attempt(status))
	}
	for range perKind {
		sent = append(sent, f.handed(false))
	}
	f.sendIntents()
	for range perKind {
		unsent = append(unsent, f.handed(false))
		lost = append(lost, ref(f.command(0)))
	}

	f.cancel(f.handler(), f.event(lost...))

	for _, d := range append(waiting, unsent...) {
		got := f.reload(d.Command().TaskID, 0)
		assert.Equal(t, model.StatusDone, got.Status())
		assert.Equal(t, model.OutcomeStopped, got.Outcome())
		reps := f.reports(d.Command().TaskID)
		require.NotEmpty(t, reps)
		assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[len(reps)-1].Status)
	}
	var withdrawn int
	require.NoError(t, f.db.Get(&withdrawn, `SELECT count(*) FROM worker_intents WHERE kind = 'run' AND withdrawn_at IS NOT NULL`))
	assert.Equal(t, perKind, withdrawn, "every Run not yet sent is withdrawn")

	named := make([]string, 0, 2*perKind)
	for _, d := range sent {
		assert.Equal(t, model.StatusTerminating, f.reload(d.Command().TaskID, 0).Status())
		named = append(named, d.ID().String())
	}
	for _, a := range lost {
		got := f.reload(a.TaskID, 0)
		assert.Equal(t, model.StatusTerminating, got.Status())
		assert.Equal(t, "worker", got.WorkerID())
		named = append(named, got.ID().String())
	}
	attempts, found := f.stopRunOf()
	require.True(t, found)
	assert.ElementsMatch(t, named, attempts, "one StopRun names every attempt that awaits the worker's answer")
	var others int
	require.NoError(t, f.db.Get(&others, `SELECT count(*) FROM worker_intents WHERE kind IN ('stop', 'claim')`))
	assert.Zero(t, others, "no intent is written per attempt")
	assert.Equal(t, 1, f.notified.count(), "every instance is told of the one StopRun")
	assert.Equal(t, 3*perKind, f.metrics.stopped)
}
