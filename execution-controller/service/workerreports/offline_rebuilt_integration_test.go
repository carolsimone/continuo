//go:build integration

package workerreports_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A row with no Run intent is judged by the longest deadline its mode's
// recipe can have carried under any setting: the longest machine timeout (24
// hours) and the longest start timeout (2 hours), plus a task's 60-second
// timeout here, or plus the longest leg timeout (168 hours), and no pod of it runs 30 seconds (the pods' grace
// period) after that, counted from its start-by time.

// claimAt runs the claim pass as if it ran at at, so the attempts it claims
// get at as their start-by time.
func (f *fixture) claimAt(t *testing.T, at time.Time) {
	t.Helper()
	f.svc.SetNow(func() time.Time { return at })
	defer f.svc.SetNow(time.Now)
	_, err := f.svc.ClaimEarlierAttempts(context.Background())
	require.NoError(t, err)
}

// earlierLeg stores a node of a compile leg that an execution-controller of
// an earlier version started itself: running, and no worker holding it.
func (f *fixture) earlierLeg(t *testing.T) *model.Deployment {
	t.Helper()
	d := model.NewCompileDeployment(legCommand(model.ModeCompile), nil, time.Now())
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Add(context.Background(), d))
	_, err := f.db.Exec(`UPDATE deployments SET status = $2, deployed_at = now() - interval '1 minute' WHERE id = $1`,
		d.ID(), string(model.StatusRunning))
	require.NoError(t, err)
	return d
}

// A terminating attempt an earlier execution-controller started, claimed from
// its worker, has no Run intent to give its Job's deadline: its deadline is
// the longest a task's recipe can have carried (the longest machine and start
// timeouts plus the task's timeout), counted from the claim, which no Job of it is
// created after. Once its worker stays offline past that moment and the grace
// period, it ends stopped; before, it waits.
func TestSettleStopsOfOfflineWorkers_SettlesAClaimedEarlierAttemptOnceNoPodOfItCanRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	due := f.earlierAttempt(t, acme.TenantID, model.StatusTerminating)
	f.claimAt(t, time.Now().Add(-26*time.Hour-5*time.Minute))
	early := f.earlierAttempt(t, acme.TenantID, model.StatusTerminating)
	f.claimAt(t, time.Now().Add(-26*time.Hour))
	f.goOffline(t)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)

	require.NoError(t, err)
	assert.Equal(t, 1, settled)
	got := f.load(t, due.ID())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, due.Command().TaskID, reports[0].TaskID)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
	assert.Contains(t, reports[0].ErrorMessage, "worker offline since ")
	assert.Equal(t, model.StatusTerminating, f.load(t, early.ID()).Status(), "its window has not passed")
}

// A release check leg's node an earlier execution-controller started, claimed
// from its worker, fails once its worker stays offline past the claim plus
// the longest deadline a leg's recipe can have carried (the longest machine
// and start timeouts plus the longest leg timeout) and the grace period, and its leg
// settles; before, it waits.
func TestSettleStopsOfOfflineWorkers_FailsAClaimedEarlierLegNodeOnceNoPodOfItCanRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	due := f.earlierLeg(t)
	f.claimAt(t, time.Now().Add(-195*time.Hour))
	early := f.earlierLeg(t)
	f.claimAt(t, time.Now().Add(-194*time.Hour))
	f.goOffline(t)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)

	require.NoError(t, err)
	assert.Equal(t, 1, settled)
	got := f.load(t, due.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Equal(t, pkgmodel.FailureReasonWorkerOffline, got.Facts().Reason)
	assert.Equal(t, "failed", f.legAggregate(t, model.ModeCompile, due.ReleaseID())["status"])
	assert.True(t, f.load(t, early.ID()).AwaitingResult(), "its window has not passed")
}

// rebuiltStopping stores the record a cancel rebuilt at rebuiltAt for an
// attempt of acme's worker that execution-controller held no record of, with
// the task's timeout the cancel named.
func (f *fixture) rebuiltStopping(t *testing.T, timeoutSeconds int64, rebuiltAt time.Time) *model.Deployment {
	t.Helper()
	cmd := command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], Attempt: 0, TimeoutSeconds: timeoutSeconds}
	d := model.NewStoppingOnWorker(cmd, nil, acme.WorkerID, rebuiltAt)
	added, err := postgres.NewDeploymentsRepository(f.db, logger()).AddAttempt(context.Background(), d)
	require.NoError(t, err)
	require.True(t, added)
	return d
}

// A record a cancel rebuilt to stop has no Run intent either: its deadline is
// the longest a task's recipe can have carried with the timeout the cancel
// named, counted from its start-by time, the longest start timeout after the
// rebuild. Once its worker stays offline past that moment and the grace
// period, it ends stopped; before, it waits. One whose cancel named no
// timeout has no known deadline, and waits for the worker's answer.
func TestSettleStopsOfOfflineWorkers_SettlesARecordACancelRebuiltOnceNoPodOfItCanRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	due := f.rebuiltStopping(t, 60, time.Now().Add(-28*time.Hour-5*time.Minute))
	early := f.rebuiltStopping(t, 60, time.Now().Add(-28*time.Hour))
	noTimeout := f.rebuiltStopping(t, 0, time.Now().Add(-200*time.Hour))
	f.goOffline(t)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)

	require.NoError(t, err)
	assert.Equal(t, 1, settled)
	assert.Equal(t, model.OutcomeStopped, f.load(t, due.ID()).Outcome())
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, due.Command().TaskID, reports[0].TaskID)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
	assert.Equal(t, model.StatusTerminating, f.load(t, early.ID()).Status(), "its window has not passed")
	assert.Equal(t, model.StatusTerminating, f.load(t, noTimeout.ID()).Status(), "no known deadline")
}
