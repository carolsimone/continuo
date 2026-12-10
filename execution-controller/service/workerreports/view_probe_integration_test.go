//go:build integration

package workerreports_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// staleViewBlock is the result block a view probe prints when the view it
// asked answers VIEW_IS_STALE.
const staleViewBlock = `{"schema_version":1,"status":"success","message":"","failures":0,` +
	`"unique_id":"analytics.fx_rates","op":"probe_views","checked":true,` +
	`"views":[{"schema":"bi","name":"fx_rates_report","ok":false,"error":"VIEW_IS_STALE"}]}`

// loadedReportMode stores a late-binding seed load of acme's worker and has
// it succeed, its dependents check listing bi.fx_rates_report outside the
// allowed set.
func (f *fixture) loadedReportMode(t *testing.T) *model.Deployment {
	t.Helper()
	d := f.handedSeed(t, seedreload.ReportMode, func(c *command.DeployTask) { c.SeedLoadMacro = true })
	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(0, "Completed successfully"), 0, dependentsCheckBlock("success", ""))))
	return d
}

// probeOf reads the view probe of the seed load d, nil when it has none.
func (f *fixture) probeOf(t *testing.T, d *model.Deployment) *model.Deployment {
	t.Helper()
	var ids []uuid.UUID
	require.NoError(t, f.db.Select(&ids, `SELECT id FROM deployments WHERE mode = 'view_probe' AND job_params->>'probe_of' = $1`,
		d.ID().String()))
	if len(ids) == 0 {
		return nil
	}
	require.Len(t, ids, 1)
	return f.load(t, ids[0])
}

// probed is the record of a view probe that printed block.
func probed(block string) model.ExitRecord {
	rec := ended(0, "")
	rec.ResultBlock = block
	return rec
}

func findings(t *testing.T, r pkgmodel.AttemptStatus, got any, want string) {
	t.Helper()
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	assert.JSONEq(t, want, string(raw), "status %s", r)
}

// A report-mode check never decides the attempt: a seed load that succeeded
// with views outside the allowed set has them probed through the worker, and
// its report waits for the probe's answer, which it then carries.
func TestExit_ALateBindingLoadThatSucceededHoldsItsReportUntilTheProbeAnswers(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.loadedReportMode(t)

	assert.Empty(t, f.reports(t), "the report waits for the probe")
	probe := f.probeOf(t, d)
	require.NotNil(t, probe)
	assert.Equal(t, command.WorkerJob{TenantID: acme.TenantID, ProbeOf: d.ID().String(), NodeID: "analytics.fx_rates",
		Views: []string{"bi.fx_rates_report"}, Try: 1, JobName: probe.JobName()}, probe.WorkerJob())
	assert.Equal(t, acme.WorkerID, probe.WorkerID(), "the probe runs on the seed load's worker")
	assert.Equal(t, []workerconn.Identity{acme}, f.notified.workers)

	require.NoError(t, f.svc.Exit(ctx, acme, probe.ID(), probed(staleViewBlock)))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	findings(t, reports[0].Status, reports[0].DependentsCheck,
		fxRatesFindings(t, seedreload.Probe{Schema: "bi", Name: "fx_rates_report", Error: "VIEW_IS_STALE"}))

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(),
		withDependentsCheck(ended(0, "Completed successfully"), 0, dependentsCheckBlock("success", ""))))
	assert.Len(t, f.reports(t), 1, "the load's record sent again changes nothing")
	assert.Nil(t, f.probeOf(t, f.handedSeed(t, seedreload.ReportMode, nil)), "a load not yet ended is probed by nothing")
}

// A probe that fails marks each view not probed, with its message; the
// attempt still succeeds.
func TestExit_AProbeThatFailsMarksTheViewsNotProbed(t *testing.T) {
	f := newFixture(t)
	d := f.loadedReportMode(t)
	require.NoError(t, f.svc.Exit(context.Background(), acme, f.probeOf(t, d).ID(), ended(1, "could not connect to the warehouse")))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	require.Len(t, reports[0].DependentsCheck.Probes, 1)
	assert.Equal(t, "not probed: could not connect to the warehouse", reports[0].DependentsCheck.Probes[0].Error)
}

// A probe whose recipe cannot be written marks each view not probed at once;
// a load that failed probes nothing.
func TestExit_AProbeThatCannotBeWrittenMarksTheViewsNotProbedAndAFailedLoadProbesNothing(t *testing.T) {
	f := newFixture(t)
	f.recipes.probeErr = errors.New("VALIDATION_IMAGE not configured")
	d := f.loadedReportMode(t)
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	require.Len(t, reports[0].DependentsCheck.Probes, 1)
	assert.Equal(t, "not probed: write the recipe of the view probe: VALIDATION_IMAGE not configured",
		reports[0].DependentsCheck.Probes[0].Error)
	assert.Nil(t, f.probeOf(t, d))

	f.recipes.probeErr = nil
	failed := f.handedSeed(t, seedreload.ReportMode, nil)
	require.NoError(t, f.svc.Exit(context.Background(), acme, failed.ID(),
		withDependentsCheck(ended(1, "Database Error"), 0, dependentsCheckBlock("success", ""))))
	assert.Nil(t, f.probeOf(t, failed), "only a load that succeeded is probed")
}

// A probe that has not answered 40 seconds after the load ended leaves its
// views not probed: the report goes, and the probe's Run, never sent, is
// withdrawn. A probe still within its 40 seconds is left to answer, and the
// answer of one already given up on changes nothing.
func TestSettleOverdueProbes_ReportsTheViewsNotProbedAfter40Seconds(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	overdue := f.loadedReportMode(t)
	waiting := f.loadedReportMode(t)
	late := f.probeOf(t, overdue)
	_, err := f.db.Exec(`UPDATE deployments SET created_at = now() - interval '41 seconds' WHERE id = $1`, late.ID())
	require.NoError(t, err)

	settled, err := f.svc.SettleOverdueProbes(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, overdue.Command().TaskID, reports[0].TaskID)
	require.Len(t, reports[0].DependentsCheck.Probes, 1)
	assert.Equal(t, "not probed: the view probe did not answer within 40s", reports[0].DependentsCheck.Probes[0].Error)
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonProbeOverdue), f.runIntent(t, late))
	assert.Equal(t, model.StatusStarting, f.probeOf(t, waiting).Status())

	require.NoError(t, f.svc.Exit(ctx, acme, late.ID(), probed(staleViewBlock)))
	assert.Len(t, f.reports(t), 1, "a probe's late answer changes nothing")
}

// An unanswered view probe has one owner, the 40-second check: the check of
// unanswered Runs leaves it alone, even once its start-by time and margin
// have passed, so the report always says why the views were not probed in
// the same words.
func TestFailUnansweredRuns_LeavesAnUnansweredViewProbeToTheOverdueCheck(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	probe := f.probeOf(t, f.loadedReportMode(t))
	_, err := f.db.Exec(`UPDATE deployments SET created_at = now() - interval '41 seconds', start_by = now() - interval '31 seconds' WHERE id = $1`, probe.ID())
	require.NoError(t, err)
	_, err = f.db.Exec(`UPDATE worker_intents SET start_by = now() - interval '31 seconds' WHERE deployment_id = $1`, probe.ID())
	require.NoError(t, err)

	failed, err := f.svc.FailUnansweredRuns(ctx)
	require.NoError(t, err)
	assert.Zero(t, failed)

	settled, err := f.svc.SettleOverdueProbes(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonProbeOverdue), f.runIntent(t, probe))
	assert.Equal(t, "not probed: the view probe did not answer within 40s", f.reports(t)[0].DependentsCheck.Probes[0].Error)
}
