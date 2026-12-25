//go:build integration

package workerreports_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acknowledgedCheckBlock is the result block a late-binding seed's check-mode
// dependents check prints when an operator acknowledged bi.fx_rates_report.
const acknowledgedCheckBlock = `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"analytics.fx_rates",` +
	`"op":"dependents_check","mode":"check","engine_family":"late_binding","drop_semantics":"late_binding","completeness":"best_effort",` +
	`"checked":true,"dependents":[` +
	`{"schema":"analytics","name":"fx_rates_current","kind":"view","owner":"","depth":1,"allowed":true},` +
	`{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"","depth":1,"allowed":true}]}`

// dropBlock is the result block the dependents drop prints when it dropped
// bi.fx_rates_report and skipped bi.fx_rates_old, which no longer reads the
// seed.
const dropBlock = `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"analytics.fx_rates",` +
	`"op":"drop_dependents","drop_semantics":"late_binding",` +
	`"dropped":[{"schema":"bi","name":"fx_rates_report","kind":"view","depth":1}],"skipped":["bi.fx_rates_old"],"failed":[]}`

// lateBindingFullRefresh stores the attempt of a late-binding seed's full
// refresh whose operator acknowledged bi.fx_rates_report and bi.fx_rates_old.
func (f *fixture) lateBindingFullRefresh(t *testing.T) *model.Deployment {
	t.Helper()
	return f.handedSeed(t, warehouse.LateBinding, func(c *command.DeployTask) {
		c.SeedLoadMacro = true
		c.DependentsCheck.Acknowledged = []string{"bi.fx_rates_report", "bi.fx_rates_old"}
	})
}

// loadedFullRefresh stores lateBindingFullRefresh's attempt and has it
// succeed.
func (f *fixture) loadedFullRefresh(t *testing.T) *model.Deployment {
	t.Helper()
	d := f.lateBindingFullRefresh(t)
	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(0, "Completed successfully"), 0, acknowledgedCheckBlock)))
	return d
}

// dropOf reads the dependents drop of the seed load d, nil when it has none.
func (f *fixture) dropOf(t *testing.T, d *model.Deployment) *model.Deployment {
	t.Helper()
	var ids []uuid.UUID
	require.NoError(t, f.db.Select(&ids, `SELECT id FROM deployments WHERE mode = 'dependents_drop' AND job_params->>'drop_for' = $1`,
		d.ID().String()))
	if len(ids) == 0 {
		return nil
	}
	require.Len(t, ids, 1)
	return f.load(t, ids[0])
}

// pastTheWait is how many seconds ago a drop was written once its seed
// load stopped waiting for it.
var pastTheWait = model.DependentsDropWait.Seconds() + 1

// dropped is the record of a dependents drop that printed block.
func dropped(block string) model.ExitRecord {
	rec := ended(0, "")
	rec.ResultBlock = block
	return rec
}

// failedDrops is every acknowledged object failed with why.
func failedDrops(why string) []pkgevents.DependentDrop {
	return []pkgevents.DependentDrop{
		{Schema: "bi", Name: "fx_rates_old", Outcome: string(pkgmodel.DependentsDropOutcomeFailed), Error: why},
		{Schema: "bi", Name: "fx_rates_report", Outcome: string(pkgmodel.DependentsDropOutcomeFailed), Error: why},
	}
}

// On a late-binding warehouse the objects an operator acknowledged survive
// the load, so once the load has succeeded they are dropped, as Postgres's
// cascade does inside the load: a try the same worker runs, written in the
// transaction that stores the load's record. The load's report waits for the
// drop's answer and carries what it did to each object.
func TestExit_ALateBindingLoadThatSucceededHoldsItsReportUntilTheDropAnswers(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.loadedFullRefresh(t)

	assert.Empty(t, f.reports(t), "the report waits for the drop")
	drop := f.dropOf(t, d)
	require.NotNil(t, drop)
	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), withDependentsCheck(ended(0, "Completed successfully"), 0, acknowledgedCheckBlock)))
	assert.Equal(t, drop.ID(), f.dropOf(t, d).ID(), "the load's record sent again writes no second drop")
	assert.Equal(t, command.WorkerJob{TenantID: acme.TenantID, Project: "sales", DropFor: d.ID().String(), Schema: "analytics", Table: "fx_rates",
		Objects: []string{"bi.fx_rates_old", "bi.fx_rates_report"}, Try: 1, JobName: drop.JobName()}, drop.WorkerJob())
	assert.Equal(t, acme.WorkerID, drop.WorkerID(), "the drop runs on the seed load's worker")
	assert.Equal(t, []workerconn.Identity{acme}, f.notified.workers)

	require.NoError(t, f.svc.Exit(ctx, acme, drop.ID(), dropped(dropBlock)))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Len(t, reports[0].DependentsCheck.Dependents, 2)
	assert.ElementsMatch(t, []pkgevents.DependentDrop{
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Outcome: string(pkgmodel.DependentsDropOutcomeDropped)},
		{Schema: "bi", Name: "fx_rates_old", Outcome: string(pkgmodel.DependentsDropOutcomeSkipped)},
	}, reports[0].DependentsCheck.Drops)

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), withDependentsCheck(ended(0, "Completed successfully"), 0, acknowledgedCheckBlock)))
	assert.Len(t, f.reports(t), 1, "the load's record sent again changes nothing")
}

// The report of a load that waits for its dependents drop is written from the
// load's row, which keeps the query list until then and no longer.
func TestExit_ALoadThatWaitedForItsDropReportsItsWholeNodeTelemetry(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.lateBindingFullRefresh(t)
	rec := withDependentsCheck(ended(0, "Completed successfully"), 0, acknowledgedCheckBlock)
	rec.NodeTelemetry = numbers()
	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))
	assert.Empty(t, f.reports(t), "the report waits for the drop")

	require.NoError(t, f.svc.Exit(ctx, acme, f.dropOf(t, d).ID(), dropped(dropBlock)))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, numbers(), reports[0].NodeTelemetry.ToDomain())
	kept := numbers()
	kept.Queries = nil
	got := f.load(t, d.ID())
	assert.Equal(t, kept, got.Facts().NodeTelemetry)
	assert.Equal(t, kept, got.LastReport().NodeTelemetry)
}

// On a late-binding warehouse too, an object outside continuo that no
// operator acknowledged stops a full refresh before dbt runs: the attempt
// fails with the check's reason and nothing is dropped.
func TestExit_ALateBindingFullRefreshStopsOnAnObjectNobodyAcknowledged(t *testing.T) {
	f := newFixture(t)
	d := f.handedSeed(t, warehouse.LateBinding, func(c *command.DeployTask) { c.SeedLoadMacro = true })
	rec := withDependentsCheck(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:" + uuid.NewString(),
		Containers: []model.ContainerEnd{{Name: "dbt-job"}}}, 1, dependentsCheckBlock("error", "unowned_dependents"))

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonUnownedDependents), reports[0].FailureReason)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Empty(t, reports[0].DependentsCheck.Drops)
	assert.Nil(t, f.dropOf(t, d), "nothing is dropped")
}

// A load that failed drops nothing, as on Postgres, where the failed load's
// transaction rolls the cascade back.
func TestExit_ALateBindingLoadThatFailedDropsNothing(t *testing.T) {
	f := newFixture(t)
	d := f.lateBindingFullRefresh(t)

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(1, "Database Error"), 0, acknowledgedCheckBlock)))

	assert.Nil(t, f.dropOf(t, d))
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Empty(t, reports[0].DependentsCheck.Drops)
}

// A drop that fails marks each acknowledged object failed, with its
// message; the load itself succeeded, so the attempt still succeeds.
func TestExit_ADropThatFailsMarksEachObjectFailed(t *testing.T) {
	f := newFixture(t)
	d := f.loadedFullRefresh(t)
	require.NoError(t, f.svc.Exit(context.Background(), acme, f.dropOf(t, d).ID(), ended(1, "could not connect to the warehouse")))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	assert.Equal(t, failedDrops("could not connect to the warehouse"), reports[0].DependentsCheck.Drops)
}

// A drop whose recipe cannot be written marks each acknowledged object
// failed at once, and the attempt still succeeds.
func TestExit_ADropThatCannotBeWrittenMarksEachObjectFailed(t *testing.T) {
	f := newFixture(t)
	f.recipes.dropErr = errors.New("VALIDATION_IMAGE not configured")
	d := f.loadedFullRefresh(t)

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	assert.Equal(t, failedDrops("write the recipe of the dependents drop: VALIDATION_IMAGE not configured"), reports[0].DependentsCheck.Drops)
	assert.Nil(t, f.dropOf(t, d))
}

// A drop that has not answered model.DependentsDropWait (55 seconds) after
// the load ended leaves each
// object failed: the report goes, and the drop's Run, never sent, is
// withdrawn. A drop still within that wait is left to answer, and the
// answer of one already given up on changes nothing.
func TestSettleOverdueDrops_ReportsEachObjectFailedAfterTheWait(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	overdue := f.loadedFullRefresh(t)
	waiting := f.loadedFullRefresh(t)
	late := f.dropOf(t, overdue)
	_, err := f.db.Exec(`UPDATE deployments SET created_at = now() - make_interval(secs => $2) WHERE id = $1`, late.ID(), pastTheWait)
	require.NoError(t, err)

	settled, err := f.svc.SettleOverdueDrops(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, overdue.Command().TaskID, reports[0].TaskID)
	assert.Equal(t, failedDrops("the dependents drop did not answer within 55s"), reports[0].DependentsCheck.Drops)
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonDropOverdue), f.runIntent(t, late))
	assert.Equal(t, model.StatusStarting, f.dropOf(t, waiting).Status())

	require.NoError(t, f.svc.Exit(ctx, acme, late.ID(), dropped(dropBlock)))
	assert.Len(t, f.reports(t), 1, "a drop's late answer changes nothing")
}

// An unanswered dependents drop has one owner, the overdue check: the
// check of unanswered Runs leaves it alone, even once its start-by time and
// margin have passed, so the report always says why the objects were not
// dropped in the same words.
func TestFailUnansweredRuns_LeavesAnUnansweredDependentsDropToTheOverdueCheck(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	drop := f.dropOf(t, f.loadedFullRefresh(t))
	_, err := f.db.Exec(`UPDATE deployments SET created_at = now() - make_interval(secs => $2), start_by = now() - interval '31 seconds' WHERE id = $1`,
		drop.ID(), pastTheWait)
	require.NoError(t, err)
	_, err = f.db.Exec(`UPDATE worker_intents SET start_by = now() - interval '31 seconds' WHERE deployment_id = $1`, drop.ID())
	require.NoError(t, err)

	failed, err := f.svc.FailUnansweredRuns(ctx)
	require.NoError(t, err)
	assert.Zero(t, failed)

	settled, err := f.svc.SettleOverdueDrops(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonDropOverdue), f.runIntent(t, drop))
	assert.Equal(t, failedDrops("the dependents drop did not answer within 55s"), f.reports(t)[0].DependentsCheck.Drops)
}

// A drop that dropped some objects and failed on others exits non-zero, and
// its result block still names what it did to each: the report carries each
// object's own outcome, not one failure for all.
func TestExit_ADropThatFailedOnSomeObjectsReportsEachObjectsOwnOutcome(t *testing.T) {
	f := newFixture(t)
	d := f.loadedFullRefresh(t)
	rec := ended(1, "permission denied for view fx_rates_old")
	rec.ResultBlock = `{"schema_version":1,"status":"error","reason":"drop_failed","message":"1 object could not be dropped","failures":1,` +
		`"unique_id":"analytics.fx_rates","op":"drop_dependents","drop_semantics":"late_binding",` +
		`"dropped":[{"schema":"bi","name":"fx_rates_report","kind":"view","depth":1}],"skipped":[],` +
		`"failed":[{"schema":"bi","name":"fx_rates_old","kind":"view","depth":1,"error":"permission denied for view fx_rates_old"}]}`

	require.NoError(t, f.svc.Exit(context.Background(), acme, f.dropOf(t, d).ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	assert.ElementsMatch(t, []pkgevents.DependentDrop{
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Outcome: string(pkgmodel.DependentsDropOutcomeDropped)},
		{Schema: "bi", Name: "fx_rates_old", Kind: "view", Outcome: string(pkgmodel.DependentsDropOutcomeFailed), Error: "permission denied for view fx_rates_old"},
	}, reports[0].DependentsCheck.Drops)
}

// The drop's exit record locks the seed load's row before the worker's
// lease row, so it cannot deadlock with a transaction that holds the seed
// load's row and then takes the lease.
func TestExit_ADropsAnswerLocksTheSeedLoadBeforeTheLease(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.loadedFullRefresh(t)
	drop := f.dropOf(t, d)

	tx, err := f.db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `SELECT id FROM deployments WHERE id = $1 FOR UPDATE`, d.ID())
	require.NoError(t, err)
	var holder int
	require.NoError(t, tx.GetContext(ctx, &holder, `SELECT pg_backend_pid()`))

	exitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	answered := make(chan error, 1)
	go func() {
		rec := dropped(dropBlock)
		rec.DoneUpTo = 1
		answered <- f.svc.Exit(exitCtx, acme, drop.ID(), rec)
	}()
	require.Eventually(t, func() bool {
		var blocked int
		return f.db.Get(&blocked, `SELECT count(*) FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))`, holder) == nil && blocked > 0
	}, 5*time.Second, 20*time.Millisecond, "the drop's answer waits for the seed load's row")

	_, err = tx.ExecContext(ctx, `UPDATE worker_connections SET done_up_to = done_up_to WHERE tenant_id = $1 AND worker_id = $2`,
		acme.TenantID, acme.WorkerID)
	require.NoError(t, err, "the lease is free while the drop's answer waits")
	require.NoError(t, tx.Commit())

	select {
	case err := <-answered:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the drop's answer did not return after the seed load's row was released")
	}
	require.Len(t, f.reports(t), 1)
}

// A drop whose Job failed with no message and printed no result still
// tells why each object was not dropped.
func TestExit_ADropThatFailedSilentlyMarksEachObjectFailedWithWhy(t *testing.T) {
	f := newFixture(t)
	d := f.loadedFullRefresh(t)
	silent := ended(1, "")
	silent.Containers[0].Reason = ""
	require.NoError(t, f.svc.Exit(context.Background(), acme, f.dropOf(t, d).ID(), silent))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, failedDrops("the drop printed no result"), reports[0].DependentsCheck.Drops)
}
