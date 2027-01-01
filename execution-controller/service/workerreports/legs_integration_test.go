//go:build integration

package workerreports_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legCommand is the command of acme's node of mode in a new release.
func legCommand(mode model.Mode) command.ValidationDeployTask {
	release := "rel-" + uuid.NewString()[:8]
	cmd := command.ValidationDeployTask{TenantID: acme.TenantID, ReleaseID: release, NodeID: "model.sales.fct_orders",
		ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders", NodeType: "dbt-model", ImageTag: "v1",
		JobName: string(mode) + "-" + uuid.NewString()[:8], CandidateSchema: "_candidate_" + release}
	switch mode {
	case model.ModeSeedBuild:
		cmd.NodeID, cmd.TableName, cmd.NodeType = "seed.sales.fx_rates", "fx_rates", "dbt-seed"
		cmd.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_current"}}
	case model.ModeCompile:
		cmd.NodeID, cmd.SchemaName, cmd.TableName, cmd.NodeType = "sales", "", "", ""
		cmd.ManifestS3URI = "s3://continuo/sales/" + release + "/manifest.json"
	case model.ModeTableCheck:
		cmd.NodeID, cmd.SchemaName, cmd.TableName, cmd.NodeType, cmd.ImageTag, cmd.CandidateSchema = "sales", "", "", "", "", ""
		cmd.Tables = []string{"analytics.fct_orders", "analytics.dim_customers"}
	}
	return cmd
}

// handedLeg stores acme's node of mode in a new release, handed to acme's
// worker with startBy as its start-by time, and its Run intent, whose recipe
// gives its Job a minute to wait for a machine and its pod a deadline of three.
func (f *fixture) handedLeg(t *testing.T, mode model.Mode, startBy time.Time) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(f.db, logger())
	cmd := legCommand(mode)
	var d *model.Deployment
	switch mode {
	case model.ModeValidation:
		d = model.NewValidationDeployment(cmd, nil, time.Now(), false)
	case model.ModeSeedBuild:
		d = model.NewSeedBuildDeployment(cmd, nil, time.Now())
	case model.ModeTableCheck:
		d = model.NewTableCheckDeployment(cmd, nil, time.Now())
	default:
		d = model.NewCompileDeployment(cmd, nil, time.Now())
	}
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acme.WorkerID, startBy))
	require.NoError(t, repo.Save(ctx, d))
	require.NoError(t, postgres.NewWorkerIntentRepository(f.db).AddRun(ctx, workerconn.RunIntent{Identity: acme, Attempt: d.ID(),
		StartBy: startBy, Recipe: recipe.Recipe{Version: recipe.Version,
			Job: recipe.Job{Name: d.JobName(), Kind: string(mode), MachineTimeoutSeconds: 60, StartTimeoutSeconds: 120, DeadlineSeconds: 180}}}))
	return d
}

// legResultsOf reads the payloads of release's results on the leg of mode:
// each validation node's, then the leg's.
func (f *fixture) legResultsOf(t *testing.T, mode model.Mode, release string) []map[string]any {
	t.Helper()
	types := map[model.Mode][]string{
		model.ModeValidation: {validation.EventTypeValidationNodeResult, validation.EventTypeValidationCompleted},
		model.ModeSeedBuild:  {validation.EventTypeSeedBuildCompleted},
		model.ModeCompile:    {validation.EventTypeCompileCompleted},
		model.ModeTableCheck: {validation.EventTypeTableCheckCompleted},
	}[mode]
	var payloads [][]byte
	require.NoError(t, f.db.Select(&payloads, `SELECT payload FROM execution_outbox WHERE event_type = ANY($1) ORDER BY created_at`,
		types))
	var out []map[string]any
	for _, p := range payloads {
		tenant, raw, err := outbox.UnwrapTenant(p)
		require.NoError(t, err)
		var m map[string]any
		require.NoError(t, json.Unmarshal(raw, &m))
		if m["release_id"] == release {
			assert.Equal(t, acme.TenantID, tenant, "a leg's result goes out under its tenant")
			out = append(out, m)
		}
	}
	return out
}

// legAggregate is the leg's own result of release, the last of its results.
func (f *fixture) legAggregate(t *testing.T, mode model.Mode, release string) map[string]any {
	t.Helper()
	results := f.legResultsOf(t, mode, release)
	require.NotEmpty(t, results, "the %s leg of %s has a result", mode, release)
	return results[len(results)-1]
}

// perNode is the one node of a leg's result.
func perNode(t *testing.T, result map[string]any) map[string]any {
	t.Helper()
	nodes, ok := result["per_node"].([]any)
	require.True(t, ok, "per_node of %v", result)
	require.Len(t, nodes, 1)
	return nodes[0].(map[string]any)
}

// A validation node whose exit record says it succeeded settles its leg: the
// node is ok, with the log the worker delivered, the leg's result goes out
// under the node's tenant, and nothing is reported to run-controller.
func TestExit_ASucceededValidationSettlesItsLeg(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeValidation, time.Now().Add(15*time.Minute))
	location, refused, err := f.svc.StoreLog(ctx, acme, d.ID(), "validated fct_orders\n")
	require.NoError(t, err)
	require.Empty(t, refused)
	rec := ended(0, "validated fct_orders")
	rec.LogLocation = location

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	got := f.load(t, d.ID())
	assert.Equal(t, "ok", got.Outcome())
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, location, got.DBTLogURI())
	results := f.legResultsOf(t, model.ModeValidation, d.ReleaseID())
	require.Len(t, results, 2, "the node's result, then the leg's")
	assert.Equal(t, "ok", results[0]["status"])
	assert.Equal(t, location, results[0]["dbt_log_uri"])
	assert.Equal(t, "ok", results[1]["aggregate_status"])
	assert.Empty(t, f.reports(t), "a leg reports nothing to run-controller")

	// The record sent again changes nothing.
	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))
	assert.Len(t, f.legResultsOf(t, model.ModeValidation, d.ReleaseID()), 2, "one node result and one leg result")
}

// A leg's node that succeeded and wrote its log to the customer's bucket
// names its attempt on its result (attempt_id), which the ui reads that log
// by, and continuo keeps no copy of the log (no dbt_log_uri). A seed-build
// node does the same on its leg's result.
func TestExit_ASucceededLegNodeNamesTheAttemptWhoseLogTheBucketHolds(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for _, mode := range []model.Mode{model.ModeValidation, model.ModeSeedBuild} {
		d := f.handedLeg(t, mode, time.Now().Add(15*time.Minute))
		rec := ended(0, "OK created sql table model fct_orders")
		rec.CustomerLog = "s3://acme-logs/continuo-logs/" + d.JobName() + "/" + d.ID().String() + "/dbt-job.log"
		rec.CustomerLogComplete = true

		require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

		var node map[string]any
		if mode == model.ModeValidation {
			node = f.legResultsOf(t, mode, d.ReleaseID())[0]
		} else {
			node = perNode(t, f.legAggregate(t, mode, d.ReleaseID()))
		}
		assert.Equal(t, "ok", node["status"], mode)
		assert.Equal(t, d.ID().String(), node["attempt_id"], mode)
		assert.NotContains(t, node, "dbt_log_uri", mode)
	}
}

// A compile whose compile container failed fails its leg, naming that
// container, as release-controller reads it back.
func TestExit_AFailedCompileNamesItsFailedContainer(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeCompile, time.Now().Add(15*time.Minute))
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:" + uuid.NewString(),
		LastLines: "Compilation Error in model fct_orders",
		Containers: []model.ContainerEnd{
			{Name: "extras-script", Init: true, Terminated: true, StartedAt: &start, FinishedAt: &start},
			{Name: "compile", Init: true, Terminated: true, ExitCode: 2, StartedAt: &start, FinishedAt: &start},
			{Name: "compile-extras"},
			{Name: recipe.StageOutContainer},
		},
		Files: []model.FileEnd{{File: model.ManifestOutput, Output: true, State: pkgmodel.WorkerFileStateMissing,
			Detail: "the stage-out step did not run: the recipe's containers did not all succeed"}}}

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	agg := f.legAggregate(t, model.ModeCompile, d.ReleaseID())
	assert.Equal(t, "failed", agg["status"])
	assert.Equal(t, "compile", perNode(t, agg)["failed_container"], "the container that failed first, not the stage-out step")
}

// A compile whose containers all succeeded but one of whose outputs was not
// stored fails its leg, naming the worker's stage-out step, which
// release-controller reads as continuo's own failure.
func TestExit_ACompileWhoseOutputWasNotStoredFailsAtTheStageOutStep(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeCompile, time.Now().Add(15*time.Minute))
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:" + uuid.NewString(), JobSucceeded: true,
		Containers: []model.ContainerEnd{
			{Name: "compile", Init: true, Terminated: true, StartedAt: &start, FinishedAt: &start},
			{Name: "compile-extras", Init: true, Terminated: true, StartedAt: &start, FinishedAt: &start},
			{Name: recipe.StageOutContainer, Terminated: true, StartedAt: &start, FinishedAt: &start},
		},
		Files: []model.FileEnd{
			{File: model.ManifestOutput, Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://continuo/tenants/default/projects/sales/r/manifest.json"},
			{File: model.CompiledCodeOutput, Output: true, State: pkgmodel.WorkerFileStateMissing,
				Detail: "storing it took longer than 2m0s"},
		}}

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	got := f.load(t, d.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Contains(t, got.Facts().Message, "compiled-code", "the facts name the output that was not stored")
	agg := f.legAggregate(t, model.ModeCompile, d.ReleaseID())
	assert.Equal(t, "failed", agg["status"])
	assert.Equal(t, recipe.StageOutContainer, perNode(t, agg)["failed_container"])
}

// A validation whose node's compiled SQL the worker refused, because it does
// not match the stamp the worker made of it when the compile staged it out,
// fails its node recipe_refused, with the worker's sentence naming
// stamp_mismatch as its message, and the leg does not try it again.
func TestExit_AValidationWhoseCompiledSQLDoesNotMatchItsStampFailsRecipeRefused(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeValidation, time.Now().Add(15*time.Minute))
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	text := "refused (stamp_mismatch): the input candidate must match the stamp of release " + d.ReleaseID() +
		", path sales/compiled/model.sales.fct_orders.sql, and it does not match the stamp kept beside it"
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalStampMismatch,
		PlatformText: text, Digest: "sha256:" + uuid.NewString(),
		Containers: []model.ContainerEnd{
			{Name: recipe.StageInContainer, Init: true, Terminated: true, ExitCode: 1, StartedAt: &start, FinishedAt: &start},
			{Name: "dbt-job"},
		},
		Files: []model.FileEnd{{File: model.CandidateInput, State: pkgmodel.WorkerFileStateRefused, Detail: "it does not match"}}}

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	got := f.load(t, d.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Equal(t, model.StatusDone, got.Status(), "no other try")
	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, got.Facts().Reason)
	assert.Equal(t, text, got.Facts().Message, "the worker's sentence, naming the rule and the stamp, is the node's message")
	results := f.legResultsOf(t, model.ModeValidation, d.ReleaseID())
	require.Len(t, results, 2, "the node's result, then the leg's")
	assert.Equal(t, "failed", results[0]["status"])
	assert.Equal(t, "failed", results[1]["aggregate_status"])
}

// Each step of a node the team's own dbt builds can fail before the main
// container starts. The node then fails with what that step said in its result
// block: its message, its reason when it names one, and the address the block
// is stored at beside the step's log.
func TestExit_AFailedStepOfAnEmptyRunFailsItsNodeWithWhatTheStepSaid(t *testing.T) {
	for name, tc := range map[string]struct {
		container, message, blockReason string
		exit                            int32
		want                            pkgmodel.FailureReason
	}{
		"the SQL cannot be written": {"empty-sql", "cannot parse the compiled SQL", "", 1, pkgmodel.FailureReasonExitCode},
		"the warehouse is out of reach": {"copy-production", "connection timed out", "warehouse_unreachable", 1,
			pkgmodel.FailureReasonWarehouseUnreachable},
		"dbt fails on the node": {"dbt-empty-run", "Database Error in model fct_orders\n  column \"amout\" does not exist", "", 1,
			pkgmodel.FailureReasonExitCode},
		"the project cannot be run": {"dbt-empty-run", "the project defines a macro named run_hooks", "empty_run_refused", 3,
			pkgmodel.FailureReasonEmptyRunRefused},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			ctx := context.Background()
			d := f.handedLeg(t, model.ModeValidation, time.Now().Add(15*time.Minute))
			block := validationresult.Block(validationresult.Result{Status: "error", Message: tc.message, Failures: 1, Reason: tc.blockReason})
			location, refused, err := f.svc.StoreLog(ctx, acme, d.ID(), "the step's log\n"+block)
			require.NoError(t, err)
			require.Empty(t, refused)
			start := time.Now().Add(-time.Minute).Truncate(time.Second)
			rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:" + uuid.NewString(), LogLocation: location,
				LastLines: "the step's log",
				Containers: []model.ContainerEnd{{Name: tc.container, Init: true, Terminated: true, ExitCode: tc.exit, Reason: "Error",
					StartedAt: &start, FinishedAt: &start, ResultBlock: block}, {Name: "dbt-job"}}}

			require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

			got := f.load(t, d.ID())
			assert.Equal(t, tc.want, got.Facts().Reason)
			assert.Equal(t, tc.container, got.Facts().FailedContainer)
			results := f.legResultsOf(t, model.ModeValidation, d.ReleaseID())
			require.Len(t, results, 2, "the node's result, then the leg's")
			assert.Equal(t, "failed", results[0]["status"])
			assert.Equal(t, tc.message, results[0]["detail"])
			assert.Equal(t, location, results[0]["dbt_log_uri"])
			assert.Equal(t, model.RunResultsKey(d), results[0]["run_results_uri"])
		})
	}
}

// readColumnsBlock is the result block of the last step of an empty run, which
// compares the SQL of analytics.fct_orders with its dbt contract: it warns of one
// column, and names message and reason when another is too small.
func readColumnsBlock(message, reason string) string {
	status, failures := "success", 0
	if message != "" {
		status, failures = "error", 1
	}
	return fmt.Sprintf(`{"schema_version":1,"status":%q,"message":%q,"failures":%d,"unique_id":"sales.analytics.fct_orders","reason":%q,`+
		`"op":"read_columns","columns":[{"name":"total","data_type":"numeric(7,2)","nullable":true}],"warnings":[%q]}`,
		status, message, failures, reason, totalHasNoSize)
}

const totalHasNoSize = "fct_orders.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."

// What the last step of an empty run warns about its node's dbt contract is
// kept with the attempt and goes out on the node's own result, which stays ok.
// A dbt contract that is too small fails the node with the step's sentence as
// its detail, and the warnings about its other columns go out too. The leg's
// result tells both again, since the node's own can arrive after it.
func TestExit_AnEmptyRunsWarningsGoOutOnItsNodesResult(t *testing.T) {
	tooSmall := "fct_orders.code: the SQL gives varchar(50), the contract allows varchar(10). Make the size in the contract 50, or remove the size."
	for name, tc := range map[string]struct {
		exit          int32
		block, status string
		detail        any
	}{
		"the node passes": {0, readColumnsBlock("", ""), "ok", nil},
		"the node fails":  {1, readColumnsBlock(tooSmall, "contract_too_small"), "failed", tooSmall},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			d := f.handedLeg(t, model.ModeValidation, time.Now().Add(15*time.Minute))
			rec := ended(tc.exit, "the step's log")
			rec.ResultBlock = tc.block

			require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

			assert.Equal(t, []string{totalHasNoSize}, f.load(t, d.ID()).Facts().Warnings)
			results := f.legResultsOf(t, model.ModeValidation, d.ReleaseID())
			require.Len(t, results, 2, "the node's result, then the leg's")
			for _, node := range []map[string]any{results[0], perNode(t, results[1])} {
				assert.Equal(t, tc.status, node["status"])
				assert.Equal(t, tc.detail, node["detail"])
				assert.Equal(t, []any{totalHasNoSize}, node["warnings"])
			}
			assert.Equal(t, tc.status, results[1]["aggregate_status"], "a warning never changes how the leg ends")
		})
	}
}

// A fix's compile whose verify login its project does not map is refused by
// the worker before any Job: the node fails recipe_refused with the worker's
// sentence, and the compile leg's result carries that sentence as its
// error_detail, which release-controller makes the release check's failure
// detail, so the fix's release check fails naming warehouse_verify and the
// project.
func TestExit_AFixsCompileRefusedForItsVerifyLoginFailsTheLegNamingTheRole(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeCompile, time.Now().Add(15*time.Minute))
	text := "refused (unknown_secret_role): container compile names the role warehouse_verify, which the worker's settings " +
		"(WORKER_SECRET_ROLES) map to no Secret for the project sales"
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalUnknownSecretRole,
		PlatformText: text, Digest: "sha256:" + uuid.NewString()}

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	got := f.load(t, d.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Equal(t, model.StatusDone, got.Status(), "no other try")
	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, got.Facts().Reason)
	agg := f.legAggregate(t, model.ModeCompile, d.ReleaseID())
	assert.Equal(t, "failed", agg["status"])
	assert.Equal(t, text, agg["error_detail"], "the leg's result names the role the worker refused")
	assert.Equal(t, true, agg["recipe_refused"], "release-controller rejects it recipe_refused, which no model call fixes")
}

// A seed build's dependents check findings, which the check's init container
// printed, travel on the seed-build leg's result, and the leg's result never
// depends on them.
func TestExit_ASeedBuildCarriesItsDependentsCheckFindings(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeSeedBuild, time.Now().Add(15*time.Minute))

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), withDependentsCheck(ended(0, ""), 0, dependentsCheckBlock("success", ""))))

	agg := f.legAggregate(t, model.ModeSeedBuild, d.ReleaseID())
	assert.Equal(t, "ok", agg["status"])
	raw, err := json.Marshal(perNode(t, agg)["dependents_check"])
	require.NoError(t, err)
	assert.JSONEq(t, fxRatesFindings(t), string(raw))
}

// A leg's node whose Run the worker never answered fails 30 seconds after
// its start-by time: its Run, never sent, is withdrawn, and its leg settles
// failed, so a release check never waits on a worker that is away.
func TestFailUnansweredRuns_AnUnansweredLegFailsItsNode(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.goOffline(t)
	// Due 15 seconds ago (its start-by time plus the 30-second margin), so
	// the judgement is not late.
	d := f.handedLeg(t, model.ModeValidation, f.dbNow(t).Add(-45*time.Second))

	failed, err := f.svc.FailUnansweredRuns(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	got := f.load(t, d.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Equal(t, pkgmodel.FailureReasonWorkerOffline, got.Facts().Reason)
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonWorkerOffline), f.runIntent(t, d))
	assert.Equal(t, "failed", f.legAggregate(t, model.ModeValidation, d.ReleaseID())["aggregate_status"])
	assert.Empty(t, f.reports(t))
}

// A leg's node the worker accepted, whose worker then stays offline, fails
// once no pod of it can run any more (its start-by time, its Job's deadline,
// the wait for a machine included, and the pods' grace period have passed):
// nobody else would end it.
func TestSettleStopsOfOfflineWorkers_AnAcceptedLegOfAnOfflineWorkerFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	due := f.handedLeg(t, model.ModeCompile, time.Now().Add(-5*time.Minute))
	early := f.handedLeg(t, model.ModeCompile, time.Now().Add(-4*time.Minute))
	f.accepted(t, due)
	f.accepted(t, early)
	f.goOffline(t)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)

	got := f.load(t, due.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Contains(t, got.Facts().Message, "worker offline since ")
	assert.Equal(t, "failed", f.legAggregate(t, model.ModeCompile, due.ReleaseID())["status"])
	assert.True(t, f.load(t, early.ID()).AwaitingResult(), "its window has not passed")
}

// A leg's node the worker accepted that its snapshot leaves out lost its Job
// while no worker watched it: it fails job_missing, its leg settles, and a
// Stop of it is written.
func TestSnapshotDone_AnAcceptedLegTheSnapshotLeavesOutFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeSeedBuild, time.Now().Add(15*time.Minute))
	f.accepted(t, d)

	require.NoError(t, f.svc.SnapshotDone(ctx, "ec-1", f.lease, nil))

	got := f.load(t, d.ID())
	assert.Equal(t, "failed", got.Outcome())
	assert.Equal(t, pkgmodel.FailureReasonJobMissing, got.Facts().Reason)
	assert.Equal(t, "failed", f.legAggregate(t, model.ModeSeedBuild, d.ReleaseID())["status"])
	assert.Contains(t, f.stopIntents(t), d.ID())
}

// tablesExistBlock is the result block of a table check Job of sales that
// found analytics.fct_orders and not analytics.dim_customers.
const tablesExistBlock = `{"schema_version":1,"status":"success","message":"1 of 2 tables are not there: analytics.dim_customers","failures":0,` +
	`"unique_id":"sales","op":"tables_exist","tables":[{"schema":"analytics","name":"fct_orders","present":true},` +
	`{"schema":"analytics","name":"dim_customers","present":false}]}`

// A table check Job's answer settles its leg: the leg's result names the
// project's Job and carries its answer, table by table, for release-controller
// to plan from.
func TestExit_ATableCheckCarriesItsAnswer(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeTableCheck, time.Now().Add(15*time.Minute))
	rec := ended(0, "")
	rec.ResultBlock = tablesExistBlock

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	agg := f.legAggregate(t, model.ModeTableCheck, d.ReleaseID())
	assert.Equal(t, "ok", agg["status"])
	node := perNode(t, agg)
	assert.Equal(t, "sales", node["node_id"])
	raw, err := json.Marshal(node["tables"])
	require.NoError(t, err)
	assert.JSONEq(t, `[{"schema":"analytics","name":"fct_orders","present":true},{"schema":"analytics","name":"dim_customers","present":false}]`, string(raw))
	assert.Empty(t, f.reports(t), "a leg reports nothing to run-controller")
}

// A table check Job that could not answer fails its leg, and the leg's result
// carries the Job's own message, the only explanation release-controller can
// give its operator.
func TestExit_AFailedTableCheckCarriesItsMessage(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	d := f.handedLeg(t, model.ModeTableCheck, time.Now().Add(15*time.Minute))
	rec := ended(1, "")
	rec.ResultBlock = `{"schema_version":1,"status":"error","message":"warehouse_unreachable: connection refused","failures":1,` +
		`"unique_id":"sales","reason":"warehouse_unreachable","op":"tables_exist","tables":[]}`

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

	agg := f.legAggregate(t, model.ModeTableCheck, d.ReleaseID())
	assert.Equal(t, "failed", agg["status"])
	node := perNode(t, agg)
	assert.Equal(t, "failed", node["status"])
	assert.Equal(t, "warehouse_unreachable: connection refused", node["error_detail"])
	assert.Empty(t, node["tables"])
}

// A release check leg's Job stopped at its deadline says so in the leg's
// result, then what its log said: a table check's in its project's entry, a
// validation's in its node's own row. It names no timeout, since no node's
// timeout bounds it.
func TestExit_ALegsJobStoppedAtItsDeadlineSaysSo(t *testing.T) {
	stoppedAtDeadline := func(lastLines string) model.ExitRecord {
		return model.ExitRecord{Ending: pkgmodel.WorkerEndingDeadlineExceeded, Digest: "sha256:late", LastLines: lastLines,
			Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 143, Reason: "Error"}}}
	}
	for name, c := range map[string]struct{ lastLines, want string }{
		"with no log":  {"", "stopped at its deadline"},
		"with its log": {"connecting to the warehouse", "stopped at its deadline\nconnecting to the warehouse"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			check := f.handedLeg(t, model.ModeTableCheck, time.Now().Add(15*time.Minute))
			require.NoError(t, f.svc.Exit(context.Background(), acme, check.ID(), stoppedAtDeadline(c.lastLines)))
			assert.Equal(t, c.want, perNode(t, f.legAggregate(t, model.ModeTableCheck, check.ReleaseID()))["error_detail"])

			node := f.handedLeg(t, model.ModeValidation, time.Now().Add(15*time.Minute))
			require.NoError(t, f.svc.Exit(context.Background(), acme, node.ID(), stoppedAtDeadline(c.lastLines)))
			assert.Equal(t, c.want, f.legResultsOf(t, model.ModeValidation, node.ReleaseID())[0]["detail"])
		})
	}
}

// killedForMemory is the exit record of an attempt whose container the platform
// killed at its memory limit, with the worker's sentence and the container's
// last lines.
func killedForMemory(container, sentence, lastLines string) model.ExitRecord {
	return model.ExitRecord{Ending: pkgmodel.WorkerEndingOutOfMemory, PlatformText: sentence, LastLines: lastLines,
		Digest:     "sha256:" + uuid.NewString(),
		Containers: []model.ContainerEnd{{Name: container, Terminated: true, ExitCode: 137, Reason: "OOMKilled"}}}
}

// A release check leg's Job killed at its memory limit fails its leg at once,
// and the leg's result says so (job_out_of_memory) with the worker's sentence,
// which names the Job, its limit and the setting that raises it, whatever the
// Job's log said last.
func TestExit_ALegsJobKilledForMemoryGivesItsLegTheWorkersSentence(t *testing.T) {
	for mode, container := range map[model.Mode]string{model.ModeCompile: "parse", model.ModeSeedBuild: "dbt-job",
		model.ModeValidation: "validate", model.ModeTableCheck: "table-check"} {
		t.Run(string(mode), func(t *testing.T) {
			f := newFixture(t)
			d := f.handedLeg(t, mode, time.Now().Add(15*time.Minute))
			sentence := "the " + string(mode) + " Job of project sales was killed at its memory limit of 2Gi; an admin can raise it (worker.projectJobSizes)"

			require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), killedForMemory(container, sentence, "12:04:01  Found 4012 models")))

			got := f.load(t, d.ID())
			assert.Equal(t, "failed", got.Outcome())
			assert.Equal(t, model.StatusDone, got.Status(), "no other try")
			assert.Equal(t, pkgmodel.FailureReasonOOMKilled, got.Facts().Reason)
			agg := f.legAggregate(t, mode, d.ReleaseID())
			assert.Equal(t, true, agg["job_out_of_memory"])
			assert.Equal(t, sentence, agg["error_detail"])
			assert.NotContains(t, agg, "recipe_refused")
			if mode == model.ModeValidation {
				assert.Equal(t, sentence+"\n12:04:01  Found 4012 models", f.legResultsOf(t, mode, d.ReleaseID())[0]["detail"])
			}
		})
	}
}
