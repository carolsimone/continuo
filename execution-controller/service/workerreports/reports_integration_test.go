//go:build integration

package workerreports_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerreports"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var acme = workerconn.Identity{TenantID: "acme", WorkerID: "worker"}

func logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

type countedStops struct{ stopped int }

func (c *countedStops) AttemptStopped()  { c.stopped++ }
func (c *countedStops) JobReaped(string) {}

// notifiedWorkers records the workers whose new intents the service told every
// instance of.
type notifiedWorkers struct {
	mu      sync.Mutex
	workers []workerconn.Identity
}

func (n *notifiedWorkers) Notify(_ context.Context, id workerconn.Identity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.workers = append(n.workers, id)
	return nil
}

// fakeWarehouse is a DependentsDropper over a warehouse it keeps in memory:
// for each seed relation, the kind of each object that reads it.
// DropDependents drops each requested object that reads the seed and skips
// the others, as the validation image's drop_dependents op does; err, when
// set, is a drop that could not run, which drops nothing. Its real adapter
// (adapters/k8s) runs a Job of the validation image against a late-binding
// warehouse, which no local test stack runs where a Job of the kind cluster
// can reach it, so no contract test holds the two together.
type fakeWarehouse struct {
	mu    sync.Mutex
	reads map[string]map[string]string
	err   error
}

func newFakeWarehouse() *fakeWarehouse {
	return &fakeWarehouse{reads: map[string]map[string]string{
		"analytics.fx_rates": {"analytics.fx_rates_current": "view", "bi.fx_rates_report": "view"},
	}}
}

func (w *fakeWarehouse) DropDependents(_ context.Context, req ports.DropRequest) ([]seedreload.Drop, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return nil, w.err
	}
	readers := w.reads[req.Schema+"."+req.Table]
	drops := make([]seedreload.Drop, 0, len(req.Objects))
	for _, object := range req.Objects {
		schema, name := seedreload.SplitObject(object)
		kind, ok := readers[object]
		if !ok {
			drops = append(drops, seedreload.Drop{Schema: schema, Name: name, Outcome: pkgmodel.DependentsDropOutcomeSkipped})
			continue
		}
		delete(readers, object)
		drops = append(drops, seedreload.Drop{Schema: schema, Name: name, Kind: kind, Outcome: pkgmodel.DependentsDropOutcomeDropped})
	}
	return drops, nil
}

// readers returns the objects that read relation, sorted.
func (w *fakeWarehouse) readers(relation string) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]string, 0, len(w.reads[relation]))
	for object := range w.reads[relation] {
		out = append(out, object)
	}
	sort.Strings(out)
	return out
}

type fixture struct {
	db       *sqlx.DB
	svc      *workerreports.Service
	uploads  map[string]string
	stops    *countedStops
	notified *notifiedWorkers
	wh       *fakeWarehouse
	lease    workerconn.Lease
	uploadMu sync.Mutex
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	f := &fixture{db: db, uploads: map[string]string{}, stops: &countedStops{}, notified: &notifiedWorkers{}, wh: newFakeWarehouse()}
	uploader := &fakes.FakeLogUploader{UploadLogFunc: func(_ context.Context, key, content string) error {
		f.uploadMu.Lock()
		defer f.uploadMu.Unlock()
		f.uploads[key] = content
		return nil
	}}
	f.svc = workerreports.New(workerreports.Deps{
		NewUoW:   func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger()) },
		Uploader: uploader, StopMetrics: f.stops, Intents: f.notified, Dropper: f.wh, Logger: logger(), ErrorMessageMaxLen: 2000,
	})
	lease, _, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(),
		workerconn.Taking{Identity: acme, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
	f.lease = lease
	return f
}

// handed stores an attempt of acme's dbt model handed to acme's worker.
func (f *fixture) handed(t *testing.T) *model.Deployment {
	t.Helper()
	return f.handedTask(t, command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1", Attempt: 2})
}

// handedSeed stores an attempt of acme's seed analytics.fx_rates handed to
// acme's worker, whose check-mode dependents check runs on family; change,
// when set, changes the dispatch first.
func (f *fixture) handedSeed(t *testing.T, family warehouse.Family, change func(*command.DeployTask)) *model.Deployment {
	t.Helper()
	cmd := command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fx_rates",
		JobName: "prod-fx-rates-" + uuid.NewString()[:6], NodeType: "dbt-seed", ImageTag: "v1", Attempt: 0,
		DependentsCheck: &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: family, Relation: "analytics.fx_rates",
			Allowed: []string{"analytics.fx_rates_current"}}}
	if change != nil {
		change(&cmd)
	}
	return f.handedTask(t, cmd)
}

// handedTask stores the attempt cmd dispatches, handed to acme's worker.
func (f *fixture) handedTask(t *testing.T, cmd command.DeployTask) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(f.db, logger())
	d := model.NewDeployment(cmd, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acme.WorkerID, time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	return d
}

func (f *fixture) load(t *testing.T, id uuid.UUID) *model.Deployment {
	t.Helper()
	tx, err := f.db.Beginx()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	d, err := postgres.NewDeploymentsRepository(tx, logger()).LoadForWorker(context.Background(), id)
	require.NoError(t, err)
	return d
}

func (f *fixture) reports(t *testing.T) []pkgevents.TaskStatusReport {
	t.Helper()
	var payloads [][]byte
	require.NoError(t, f.db.Select(&payloads, `SELECT payload FROM execution_outbox WHERE event_type = $1 ORDER BY created_at`,
		event.EventTypeTaskStatusReport))
	out := make([]pkgevents.TaskStatusReport, len(payloads))
	for i, p := range payloads {
		_, raw, err := outbox.UnwrapTenant(p)
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(raw, &out[i]))
	}
	return out
}

func (f *fixture) doneUpTo(t *testing.T) int64 {
	t.Helper()
	var n int64
	require.NoError(t, f.db.Get(&n, `SELECT done_up_to FROM worker_connections WHERE tenant_id = $1 AND worker_id = $2`,
		acme.TenantID, acme.WorkerID))
	return n
}

func ended(exit int32, lastLines string) model.ExitRecord {
	start, end := time.Now().Add(-time.Minute).Truncate(time.Second), time.Now().Truncate(time.Second)
	ending := pkgmodel.WorkerEndingNone
	return model.ExitRecord{Ending: ending, Digest: "sha256:" + uuid.NewString(), LastLines: lastLines,
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: exit, Reason: "Completed",
			StartedAt: &start, FinishedAt: &end}}}
}

// dependentsCheckBlock is the result block a seed's dependents check prints,
// with status and reason, listing bi.fx_rates_report outside the allowed set
// and analytics.fx_rates_current inside it.
func dependentsCheckBlock(status, reason string) string {
	message, failures := "", 0
	if status == "error" {
		message, failures = reason+": bi.fx_rates_report (view, owner bi)", 1
	}
	return fmt.Sprintf(`{"schema_version":1,"status":%q,"message":%q,"failures":%d,"unique_id":"analytics.fx_rates","reason":%q,`+
		`"op":"dependents_check","drop_semantics":"cascade","completeness":"exact","checked":true,"dependents":[`+
		`{"schema":"analytics","name":"fx_rates_current","kind":"view","owner":"analytics","depth":1,"allowed":true},`+
		`{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"bi","depth":1,"allowed":false}]}`,
		status, message, failures, reason)
}

// fxRatesFindings is what dependentsCheckBlock lists, as a report carries it.
func fxRatesFindings(t *testing.T) string {
	t.Helper()
	raw, err := json.Marshal(pkgevents.DependentsCheckFindingsOf(&seedreload.Findings{DropSemantics: "cascade", Completeness: "exact",
		Checked: true, Dependents: []seedreload.Dependent{
			{Schema: "analytics", Name: "fx_rates_current", Kind: "view", Owner: "analytics", Depth: 1, Allowed: true},
			{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1}}}))
	require.NoError(t, err)
	return string(raw)
}

// withDependentsCheck is rec with the dependents-check init container that
// ran first, exited exit and printed block.
func withDependentsCheck(rec model.ExitRecord, exit int32, block string) model.ExitRecord {
	start := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	check := model.ContainerEnd{Name: model.DependentsCheckContainer, Init: true, Terminated: true, ExitCode: exit,
		StartedAt: &start, FinishedAt: &start, ResultBlock: block}
	rec.Containers = append([]model.ContainerEnd{check}, rec.Containers...)
	return rec
}

// A check that stopped a seed's load before dbt ran fails the attempt with
// the check's reason, and its report carries the findings, as when
// execution-controller's own Job watch reads the check's log.
func TestExit_ADependentsCheckThatStoppedTheLoadFailsTheAttemptWithItsReason(t *testing.T) {
	f := newFixture(t)
	d := f.handedSeed(t, warehouse.SchemaBound, nil)
	rec := withDependentsCheck(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:" + uuid.NewString(),
		Containers: []model.ContainerEnd{{Name: "dbt-job"}}}, 1, dependentsCheckBlock("error", "unowned_dependents"))

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonUnownedDependents), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInvalid), reports[0].FailureClass)
	assert.Equal(t, "unowned_dependents: bi.fx_rates_report (view, owner bi)", reports[0].ErrorMessage)
	got, err := json.Marshal(reports[0].DependentsCheck)
	require.NoError(t, err)
	assert.JSONEq(t, fxRatesFindings(t), string(got))
	assert.Equal(t, []string{"analytics.fx_rates_current", "bi.fx_rates_report"}, f.wh.readers("analytics.fx_rates"))
}

// acknowledgedCheckBlock is the result block a late-binding seed's check-mode
// dependents check prints when an operator acknowledged bi.fx_rates_report.
const acknowledgedCheckBlock = `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"analytics.fx_rates",` +
	`"op":"dependents_check","mode":"check","engine_family":"late_binding","drop_semantics":"late_binding","completeness":"best_effort",` +
	`"checked":true,"dependents":[` +
	`{"schema":"analytics","name":"fx_rates_current","kind":"view","owner":"","depth":1,"allowed":true},` +
	`{"schema":"bi","name":"fx_rates_report","kind":"view","owner":"","depth":1,"allowed":true}]}`

// lateBindingFullRefresh stores the attempt of a late-binding seed's full
// refresh whose operator acknowledged bi.fx_rates_report and bi.fx_rates_old.
func (f *fixture) lateBindingFullRefresh(t *testing.T) *model.Deployment {
	t.Helper()
	return f.handedSeed(t, warehouse.LateBinding, func(c *command.DeployTask) {
		c.SeedLoadMacro = true
		c.DependentsCheck.Acknowledged = []string{"bi.fx_rates_report", "bi.fx_rates_old"}
	})
}

// On a late-binding warehouse the objects an operator acknowledged survive
// the load, so once the load has succeeded execution-controller drops them,
// as Postgres's cascade does inside the load, and the report carries what
// the drop did to each object next to the check's findings. An object that
// no longer reads the seed is skipped.
func TestExit_ALateBindingLoadThatSucceededDropsTheObjectsAnOperatorAcknowledged(t *testing.T) {
	f := newFixture(t)
	d := f.lateBindingFullRefresh(t)

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(0, "Completed successfully"), 0, acknowledgedCheckBlock)))

	assert.Equal(t, []string{"analytics.fx_rates_current"}, f.wh.readers("analytics.fx_rates"), "the acknowledged view is gone; continuo's view stays")
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Len(t, reports[0].DependentsCheck.Dependents, 2)
	assert.ElementsMatch(t, []pkgevents.DependentDrop{
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Outcome: string(pkgmodel.DependentsDropOutcomeDropped)},
		{Schema: "bi", Name: "fx_rates_old", Outcome: string(pkgmodel.DependentsDropOutcomeSkipped)},
	}, reports[0].DependentsCheck.Drops)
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
	assert.Equal(t, string(pkgmodel.FailureClassInvalid), reports[0].FailureClass)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Empty(t, reports[0].DependentsCheck.Drops)
	assert.Equal(t, []string{"analytics.fx_rates_current", "bi.fx_rates_report"}, f.wh.readers("analytics.fx_rates"))
}

// A load that failed drops nothing, as on Postgres, where the failed load's
// transaction rolls the cascade back.
func TestExit_ALateBindingLoadThatFailedDropsNothing(t *testing.T) {
	f := newFixture(t)
	d := f.lateBindingFullRefresh(t)

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(1, "Database Error"), 0, acknowledgedCheckBlock)))

	assert.Equal(t, []string{"analytics.fx_rates_current", "bi.fx_rates_report"}, f.wh.readers("analytics.fx_rates"))
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Empty(t, reports[0].DependentsCheck.Drops)
}

// A drop that cannot run marks each acknowledged object failed, with why;
// the load itself succeeded, so the attempt still succeeds.
func TestExit_ADropThatCannotRunMarksEachObjectFailed(t *testing.T) {
	f := newFixture(t)
	f.wh.err = errors.New("the drop Job did not end: context deadline exceeded")
	d := f.lateBindingFullRefresh(t)

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		withDependentsCheck(ended(0, ""), 0, acknowledgedCheckBlock)))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
	require.NotNil(t, reports[0].DependentsCheck)
	assert.Equal(t, []pkgevents.DependentDrop{
		{Schema: "bi", Name: "fx_rates_old", Outcome: string(pkgmodel.DependentsDropOutcomeFailed), Error: "the drop Job did not end: context deadline exceeded"},
		{Schema: "bi", Name: "fx_rates_report", Outcome: string(pkgmodel.DependentsDropOutcomeFailed), Error: "the drop Job did not end: context deadline exceeded"},
	}, reports[0].DependentsCheck.Drops)
}

// continuo-dbt names why it refused an operator's full refresh of a seed on
// the dbt container's termination message: the attempt fails with that
// reason, which run-controller never retries.
func TestExit_AFullRefreshContinuoDbtRefusedFailsWithItsReason(t *testing.T) {
	f := newFixture(t)
	d := f.handedSeed(t, warehouse.SchemaBound, func(c *command.DeployTask) { c.OverridesFullRefreshSetting = true })
	rec := withDependentsCheck(ended(3, "dbt seed done"), 0, dependentsCheckBlock("success", ""))
	rec.Containers[1].Reason = "Error"
	rec.Containers[1].Message = "seed_full_refresh_kept_table: dbt kept the table of analytics.fx_rates and only inserted its rows (INSERT)"

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonSeedFullRefreshKeptTable), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInvalid), reports[0].FailureClass)
}

// The worker's acceptance records the Job as created and saves its "done up
// to"; its main container starting moves the attempt to running and reports
// it running.
func TestProgress_AcceptedThenRunningIsReportedRunning(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	ctx := context.Background()

	require.NoError(t, f.svc.Progress(ctx, acme, workerconn.Progress{Attempt: d.ID(), AcceptedIntent: 5, DoneUpTo: 5}))
	got := f.load(t, d.ID())
	assert.NotNil(t, got.DeployedAt(), "the worker created the Job")
	assert.Equal(t, int64(5), f.doneUpTo(t))

	since := time.Now().Truncate(time.Second)
	running := workerconn.Progress{Attempt: d.ID(), Running: &workerconn.ContainerRunning{Container: "dbt-job", Main: true, Since: since}}
	require.NoError(t, f.svc.Progress(ctx, acme, running))
	require.NoError(t, f.svc.Progress(ctx, acme, running), "a repeated progress changes nothing")
	got = f.load(t, d.ID())
	assert.Equal(t, model.StatusRunning, got.Status())
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusRunning, reports[0].Status)
}

// A succeeded exit record settles the attempt succeeded and frees its Job
// capacity; the record is stored once.
func TestExit_SucceededSettlesTheAttemptOnce(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	ctx := context.Background()
	rec := ended(0, "Completed successfully")

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))
	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec), "a repeated record is answered stored")

	got := f.load(t, d.ID())
	assert.Equal(t, model.StatusDone, got.Status(), "Job capacity is free")
	assert.Equal(t, "ok", got.Outcome())
	assert.Equal(t, rec.Digest, got.ExitDigest())
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reports[0].Status)
}

// A failed exit record reports the failure with the record's last lines as
// its message: a long row dump the worker cut to 5 rows and a count line,
// then the error line.
func TestExit_FailedReportsTheLastLinesItCarries(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	rows := []string{"| id | amount |", "| 1 | 10 |", "| 2 | 20 |", "| 3 | 30 |", "| 4 | 40 |",
		"… 995 more rows like these were cut", "Database Error in model fct_orders: division by zero"}
	rec := ended(1, strings.Join(rows, "\n"))

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	r := reports[0]
	assert.Equal(t, pkgmodel.AttemptStatusFailed, r.Status)
	assert.Equal(t, string(pkgmodel.FailureReasonExitCode), r.FailureReason)
	assert.Equal(t, strings.Join(rows, "\n"), r.ErrorMessage)
	assert.Equal(t, strings.Join(rows, "\n"), f.load(t, d.ID()).Facts().LogMessage, "the attempt's facts keep the same message")
}

// A Python node's harness that finds its image does not hash to the content
// hash its dispatch carried prints a result block naming
// image_contract_mismatch, which the exit record carries: the attempt fails
// invalid image_contract_mismatch, with the block's message, and run-controller
// never retries it.
func TestExit_APythonImageThatIsNotTheReleasedCodeFailsImageContractMismatch(t *testing.T) {
	f := newFixture(t)
	d := f.handedTask(t, command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "crm", SchemaName: "analytics", TableName: "churn_score",
		JobName: "prod-churn-score-" + uuid.NewString()[:6], NodeType: "python-node", ImageTag: "registry.acme.com/crm-python:v7",
		ContentHash: "sha256:5c3a", Attempt: 1})
	rec := ended(1, "contract hash mismatch")
	rec.Containers[0].Name = "python-job"
	rec.ResultBlock = `{"schema_version":1,"status":"error","message":"the image's contract does not hash to sha256:5c3a",` +
		`"failures":1,"unique_id":"analytics.churn_score","reason":"image_contract_mismatch"}`

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	r := reports[0]
	assert.Equal(t, pkgmodel.AttemptStatusFailed, r.Status)
	assert.Equal(t, string(pkgmodel.FailureReasonImageContractMismatch), r.FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInvalid), r.FailureClass)
	assert.Equal(t, "the image's contract does not hash to sha256:5c3a", r.ErrorMessage)
}

// A refused Run's "done up to" is saved with its exit record; the attempt
// fails recipe_refused, which run-controller never retries.
func TestExit_ARefusalSavesItsDoneUpToWithTheRecord(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalRecipeUnsupported,
		PlatformText: "recipe version 9, not 1", Digest: "sha256:refused", Intent: 7, DoneUpTo: 7}

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))

	assert.Equal(t, int64(7), f.doneUpTo(t))
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, string(pkgmodel.FailureReasonRecipeRefused), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInvalid), reports[0].FailureClass)
	assert.Contains(t, reports[0].ErrorMessage, "recipe version 9")
}

// A Job deleted after a stop was asked for ends the attempt stopped.
func TestExit_AJobDeletedAfterAStopIsReportedStopped(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	ctx := context.Background()
	_, err := d.Stop(time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Save(ctx, d))

	require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), model.ExitRecord{Ending: pkgmodel.WorkerEndingVanished, Digest: "sha256:v"}))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
	assert.Equal(t, 1, f.stops.stopped)
}

// A Run the worker accepts after a stop was asked for is recorded accepted,
// and execution-controller deletes no Job: the StopRun numbered after the Run
// stops it in the worker's cluster.
func TestProgress_AnAttemptStoppedBeforeItsJobIsLeftToTheStopRun(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	ctx := context.Background()
	_, err := d.Stop(time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Save(ctx, d))

	require.NoError(t, f.svc.Progress(ctx, acme, workerconn.Progress{Attempt: d.ID(), AcceptedIntent: 3, DoneUpTo: 3}))

	got, err := postgres.NewDeploymentsRepository(f.db, logger()).LoadForWorker(ctx, d.ID())
	require.NoError(t, err)
	assert.NotNil(t, got.DeployedAt(), "the Job is recorded created")
	assert.Equal(t, model.StatusTerminating, got.Status())
}

// The worker's answers to a StopRun end the attempt stopped: an attempt it
// holds nothing of (unknown_attempt), once a stop was asked for, and a Run it
// refused because its run was stopped first (run_fenced).
func TestExit_TheAnswersToAStopRunEndTheAttemptStopped(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	for i, rec := range []model.ExitRecord{
		{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:u"},
		{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalRunFenced, Digest: "sha256:f"},
	} {
		d := f.handed(t)
		_, err := d.Stop(time.Now())
		require.NoError(t, err)
		require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Save(ctx, d))

		require.NoError(t, f.svc.Exit(ctx, acme, d.ID(), rec))

		reports := f.reports(t)
		require.Len(t, reports, i+1, rec.Ending)
		assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[i].Status, rec.Ending)
		assert.Equal(t, i+1, f.stops.stopped, rec.Ending)
	}
}

// Another worker's attempt, and an attempt execution-controller does not
// hold, change nothing.
func TestExit_AnAttemptOfAnotherWorkerChangesNothing(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	ctx := context.Background()
	other := workerconn.Identity{TenantID: "globex", WorkerID: "worker"}

	require.NoError(t, f.svc.Exit(ctx, other, d.ID(), ended(0, "")))
	require.NoError(t, f.svc.Exit(ctx, acme, uuid.New(), ended(0, "")))
	require.NoError(t, f.svc.Progress(ctx, other, workerconn.Progress{Attempt: d.ID(), AcceptedIntent: 1}))

	assert.Equal(t, model.StatusStarting, f.load(t, d.ID()).Status())
	assert.Nil(t, f.load(t, d.ID()).DeployedAt())
	assert.Empty(t, f.reports(t))
}

// The log the worker delivers is stored as the observer stores a log: its
// text under the attempt's log key, the result block it printed under its
// run results key.
func TestStoreLog_StoresTheLogUnderTheObserversKeys(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	block := `{"status":"success","message":"ok"}`
	log := "line one\n" + validationresult.SentinelBegin + "\n" + block + "\n" + validationresult.SentinelEnd + "\nline two"

	location, refused, err := f.svc.StoreLog(context.Background(), acme, d.ID(), log)

	require.NoError(t, err)
	assert.Empty(t, refused)
	assert.Equal(t, model.LogKey(d), location)
	assert.Equal(t, "line one\n\nline two", f.uploads[model.LogKey(d)])
	assert.Equal(t, block, f.uploads[model.RunResultsKey(d)])

	_, refused, err = f.svc.StoreLog(context.Background(), workerconn.Identity{TenantID: "globex", WorkerID: "worker"}, d.ID(), log)
	require.NoError(t, err)
	assert.NotEmpty(t, refused, "another tenant's worker stores nothing for acme")

	rec := ended(0, "")
	rec.LogLocation = location
	rec.ResultBlock = block
	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), rec))
	facts := f.load(t, d.ID()).Facts()
	assert.Equal(t, model.LogKey(d), facts.LogKey)
	assert.Equal(t, model.RunResultsKey(d), facts.RunResultsKey)
}

// accepted records that the worker created the attempt's Job.
func (f *fixture) accepted(t *testing.T, d *model.Deployment) {
	t.Helper()
	require.NoError(t, f.svc.Progress(context.Background(), acme, workerconn.Progress{Attempt: d.ID(), AcceptedIntent: 5, DoneUpTo: 5}))
}

// stopIntents lists the attempts that have a Stop intent.
func (f *fixture) stopIntents(t *testing.T) []uuid.UUID {
	t.Helper()
	var ids []uuid.UUID
	require.NoError(t, f.db.Select(&ids, `SELECT deployment_id FROM worker_intents WHERE kind = 'stop' ORDER BY id`))
	return ids
}

// An attempt the execution-controller holds as accepted, with no exit record,
// that the worker's snapshot does not list lost its Job while no worker
// watched it: in the one transaction that handles the snapshot's end it fails
// as job_missing, an infrastructure failure run-controller retries, and a
// Stop of it is written, so the retry's Run finds the Job gone if it exists
// after all.
func TestSnapshotDone_AnAcceptedAttemptTheSnapshotLeavesOutFailsJobMissingWithAStop(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)

	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))

	got := f.load(t, d.ID())
	assert.Equal(t, model.StatusDone, got.Status(), "its Job capacity is free")
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonJobMissing), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInfra), reports[0].FailureClass)
	assert.Equal(t, []uuid.UUID{d.ID()}, f.stopIntents(t))
	assert.Equal(t, []workerconn.Identity{acme}, f.notified.workers, "every instance hears of the Stop once the transaction commits")
}

// An attempt the snapshot lists is kept, and so is every attempt the worker
// never accepted, whose Run is sent again.
func TestSnapshotDone_KeepsTheAttemptsTheWorkerHoldsOrNeverAccepted(t *testing.T) {
	f := newFixture(t)
	listed, unaccepted := f.handed(t), f.handed(t)
	f.accepted(t, listed)

	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, []uuid.UUID{listed.ID()}))

	assert.Equal(t, model.StatusStarting, f.load(t, listed.ID()).Status())
	assert.Equal(t, model.StatusStarting, f.load(t, unaccepted.ID()).Status())
	assert.Empty(t, f.reports(t))
	assert.Empty(t, f.stopIntents(t))
	assert.Empty(t, f.notified.workers)
}

// An attempt that has its exit record is kept: the snapshot of a worker whose
// Job is long gone does not list it.
func TestSnapshotDone_KeepsAnAttemptThatHasItsExitRecord(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), ended(0, "Completed successfully")))
	before := len(f.reports(t))

	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))

	assert.Equal(t, "ok", f.load(t, d.ID()).Outcome())
	assert.Len(t, f.reports(t), before, "nothing more is reported")
	assert.Empty(t, f.stopIntents(t))
}

// An attempt asked to stop whose Job the worker does not list ends stopped,
// since its Job's deletion is what the stop asked for.
func TestSnapshotDone_AnAttemptAskedToStopEndsStopped(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	d = f.load(t, d.ID())
	_, err := d.Stop(time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Save(context.Background(), d))

	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
	assert.Equal(t, 1, f.stops.stopped)
}

// Only the attempts of the worker whose snapshot ended are judged.
func TestSnapshotDone_JudgesOnlyTheReportingWorkersAttempts(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	_, err := f.db.Exec(`UPDATE deployments SET worker_id = 'other-worker' WHERE id = $1`, d.ID())
	require.NoError(t, err)

	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))

	assert.Equal(t, model.StatusStarting, f.load(t, d.ID()).Status())
	assert.Empty(t, f.reports(t))
}

// A snapshot handled by an instance that no longer holds the worker's lease
// at that epoch judges nothing: the worker's newer connection sends a snapshot
// of its own, which may list Jobs this one did not.
func TestSnapshotDone_ALeaseThatMovedOnJudgesNothing(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	stale := f.lease
	stale.Epoch--

	err := f.svc.SnapshotDone(context.Background(), "ec-1", stale, nil)

	assert.ErrorIs(t, err, workerconn.ErrLeaseLost)
	assert.Equal(t, model.StatusStarting, f.load(t, d.ID()).Status())
	assert.Empty(t, f.stopIntents(t))
}

// The same snapshot's end handled twice fails the attempt once.
func TestSnapshotDone_HandledTwiceChangesNothingTheSecondTime(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))
	require.NoError(t, f.svc.SnapshotDone(context.Background(), "ec-1", f.lease, nil))

	assert.Len(t, f.reports(t), 1)
	assert.Equal(t, []uuid.UUID{d.ID()}, f.stopIntents(t))
}

// The answer to a Claim that the worker holds nothing of the attempt ends the
// attempt as lost, an infrastructure failure run-controller retries.
func TestExit_AnUnknownAttemptIsReportedLost(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(),
		model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:unknown", PlatformText: "the worker holds no Job of the attempt", Intent: 3, DoneUpTo: 3}))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonAttemptLost), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInfra), reports[0].FailureClass)
	assert.Equal(t, int64(3), f.doneUpTo(t))
}

// An attempt asked to stop ends stopped once the worker's record says it
// stopped it.
func TestExit_AStoppedEndingIsReportedStopped(t *testing.T) {
	f := newFixture(t)
	d := f.handed(t)
	f.accepted(t, d)
	d = f.load(t, d.ID())
	_, err := d.Stop(time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(f.db, logger()).Save(context.Background(), d))

	require.NoError(t, f.svc.Exit(context.Background(), acme, d.ID(), model.ExitRecord{Ending: pkgmodel.WorkerEndingStopped, Digest: "sha256:stopped",
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 143, Reason: "Error"}}}))

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
}

// stoppedLongAgo stores an attempt of acme's worker, asked to stop, whose
// start-by time lies startByAgo in the past, with the Run intent that gave
// its Job a deadline of three minutes.
func (f *fixture) stoppedLongAgo(t *testing.T, startByAgo time.Duration) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(f.db, logger())
	d := model.NewDeployment(command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1", Attempt: 0,
		TimeoutSeconds: 60}, nil, time.Now().Add(-startByAgo))
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acme.WorkerID, time.Now().Add(-startByAgo)))
	d.MarkAccepted(time.Now().Add(-startByAgo))
	_, err := d.Stop(time.Now())
	require.NoError(t, err)
	require.NoError(t, repo.Save(ctx, d))
	require.NoError(t, postgres.NewWorkerIntentRepository(f.db).AddRun(ctx, workerconn.RunIntent{Identity: acme, Attempt: d.ID(),
		StartBy: *d.StartBy(), Recipe: recipe.Recipe{Version: recipe.Version,
			Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask, StartTimeoutSeconds: 120, DeadlineSeconds: 180}}}))
	return d
}

// goOffline closes the worker's connection, as its instance does when the
// connection drops.
func (f *fixture) goOffline(t *testing.T) {
	t.Helper()
	require.NoError(t, postgres.NewWorkerConnectionRepository(f.db).Release(context.Background(), "ec-1", f.lease,
		workerconn.DisconnectMissedHeartbeats))
}

// An attempt asked to stop whose worker stays away is settled stopped once
// its start-by time plus its Job's deadline (and the pods' grace period) has
// passed: by then Kubernetes stopped every pod of it.
// The report notes since when the worker is offline. Before the window ends,
// or while the worker is connected, the attempt waits for the worker.
func TestSettleStopsOfOfflineWorkers_SettlesAnAttemptOnceNoPodOfItCanRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	// The window is the Job's 3m deadline + 30s grace.
	due := f.stoppedLongAgo(t, 4*time.Minute)
	early := f.stoppedLongAgo(t, 3*time.Minute)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)
	require.NoError(t, err)
	assert.Zero(t, settled, "a connected worker sends the exit record itself")

	f.goOffline(t)
	settled, err = f.svc.SettleStopsOfOfflineWorkers(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)

	got := f.load(t, due.ID())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reports[0].Status)
	assert.Contains(t, reports[0].ErrorMessage, "worker offline since ")
	assert.Equal(t, 1, f.stops.stopped)
	assert.Equal(t, model.StatusTerminating, f.load(t, early.ID()).Status(), "its window has not passed")

	again, err := f.svc.SettleStopsOfOfflineWorkers(ctx)
	require.NoError(t, err)
	assert.Zero(t, again, "a settled attempt is settled once")

	// The worker returns and sends the exit record of the settled attempt:
	// it is answered stored and changes nothing.
	require.NoError(t, f.svc.Exit(ctx, acme, due.ID(), model.ExitRecord{Ending: pkgmodel.WorkerEndingStopped, Digest: "sha256:late"}))
	assert.Len(t, f.reports(t), 1)
}

// unanswered stores an attempt of acme's worker whose Run, with no number
// yet, had to start startByAgo ago and that the worker has not answered.
func (f *fixture) unanswered(t *testing.T, startByAgo time.Duration) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(f.db, logger())
	d := model.NewDeployment(command.DeployTask{TenantID: acme.TenantID, TaskID: uuid.NewString(), RunID: uuid.NewString(),
		ScheduleName: "daily", ProjectName: "sales", SchemaName: "analytics", TableName: "fct_orders",
		JobName: "prod-fct-orders-" + uuid.NewString()[:6], NodeType: "dbt-model", ImageTag: "v1", Attempt: 0,
		TimeoutSeconds: 60}, nil, time.Now().Add(-startByAgo-time.Minute))
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acme.WorkerID, f.dbNow(t).Add(-startByAgo)))
	require.NoError(t, repo.Save(ctx, d))
	require.NoError(t, postgres.NewWorkerIntentRepository(f.db).AddRun(ctx, workerconn.RunIntent{Identity: acme, Attempt: d.ID(),
		StartBy: *d.StartBy(), Recipe: recipe.Recipe{Version: recipe.Version,
			Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask, StartTimeoutSeconds: 60, DeadlineSeconds: 120}}}))
	return d
}

// dbNow reads the database's clock, which the start-by margin is judged on.
func (f *fixture) dbNow(t *testing.T) time.Time {
	t.Helper()
	var now time.Time
	require.NoError(t, f.db.Get(&now, `SELECT now()`))
	return now
}

// sendRun gives the attempt's Run intent a number, as the instance holding
// the worker's lease does when it sends it.
func (f *fixture) sendRun(t *testing.T, d *model.Deployment) {
	t.Helper()
	_, err := f.db.Exec(`UPDATE worker_intents SET number = 1, numbered_at = now() WHERE deployment_id = $1 AND kind = 'run'`, d.ID())
	require.NoError(t, err)
}

// runIntent reads whether the attempt's Run intent was withdrawn and why.
func (f *fixture) runIntent(t *testing.T, d *model.Deployment) (withdrawnBecause string) {
	t.Helper()
	require.NoError(t, f.db.Get(&withdrawnBecause, `SELECT coalesce(withdrawn_because, '') FROM worker_intents
		WHERE deployment_id = $1 AND kind = 'run'`, d.ID()))
	return withdrawnBecause
}

// A Run the worker has not answered fails 30 seconds after its start-by time,
// not at it. Its worker is offline and the Run was never sent, so the same
// transaction withdraws the Run (worker_offline), and the attempt fails
// worker_offline, an infrastructure failure run-controller retries, and frees
// its Job capacity. No Stop is written: no Job of a Run never sent can exist.
func TestFailUnansweredRuns_AnUnsentRunOfAnOfflineWorkerIsWithdrawnAndFailsWorkerOffline(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.goOffline(t)
	waiting := f.unanswered(t, 20*time.Second)
	due := f.unanswered(t, 31*time.Second)

	failed, err := f.svc.FailUnansweredRuns(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	got := f.load(t, due.ID())
	assert.Equal(t, model.StatusDone, got.Status(), "its Job capacity is freed")
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, reports[0].Status)
	assert.Equal(t, string(pkgmodel.FailureReasonWorkerOffline), reports[0].FailureReason)
	assert.Equal(t, string(pkgmodel.FailureClassInfra), reports[0].FailureClass)
	assert.Contains(t, reports[0].ErrorMessage, "worker offline since ")
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonWorkerOffline), f.runIntent(t, due))
	assert.Empty(t, f.stopIntents(t))

	assert.Equal(t, model.StatusStarting, f.load(t, waiting.ID()).Status(), "20 seconds after its start-by time the worker may still answer")
	assert.Empty(t, f.runIntent(t, waiting))

	again, err := f.svc.FailUnansweredRuns(ctx)
	require.NoError(t, err)
	assert.Zero(t, again, "a failed attempt fails once")
}

// A Run that was sent may have reached the worker, which may have created its
// Job before the connection dropped: the failure writes a Stop of the attempt
// in the same transaction, so the worker deletes that Job before the retry's
// Run, numbered after the Stop, reaches it.
func TestFailUnansweredRuns_ASentRunGetsAStopInTheSameTransaction(t *testing.T) {
	f := newFixture(t)
	f.goOffline(t)
	d := f.unanswered(t, 31*time.Second)
	f.sendRun(t, d)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	assert.Equal(t, []uuid.UUID{d.ID()}, f.stopIntents(t))
	assert.Empty(t, f.runIntent(t, d), "a sent Run is not withdrawn")
	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, string(pkgmodel.FailureReasonWorkerOffline), reports[0].FailureReason)
	assert.Equal(t, []workerconn.Identity{acme}, f.notified.workers, "every instance hears of the Stop after the commit")
}

// A worker connected since before the start-by time that got no answer to
// give means continuo's control plane did not deliver the Run: the attempt fails
// control_plane_unavailable, which run-controller retries without using the
// task's retry budget, and its unsent Run is withdrawn for that reason.
func TestFailUnansweredRuns_AConnectedWorkerThatGotNoRunFailsControlPlaneUnavailable(t *testing.T) {
	f := newFixture(t)
	_, err := f.db.Exec(`UPDATE worker_connections SET connected_since = now() - interval '5 minutes'
		WHERE tenant_id = $1 AND worker_id = $2`, acme.TenantID, acme.WorkerID)
	require.NoError(t, err)
	d := f.unanswered(t, 31*time.Second)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, string(pkgmodel.FailureReasonControlPlaneUnavailable), reports[0].FailureReason)
	assert.Contains(t, reports[0].ErrorMessage, "continuo could not deliver the Run in time; it runs again")
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonControlPlaneUnavailable), f.runIntent(t, d))
}

// A Run the worker accepted, or answered with its exit record, is no longer
// unanswered, whatever its start-by time.
func TestFailUnansweredRuns_LeavesARunTheWorkerAnswered(t *testing.T) {
	f := newFixture(t)
	f.goOffline(t)
	d := f.unanswered(t, 31*time.Second)
	f.accepted(t, d)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Zero(t, failed)
	assert.Equal(t, model.StatusStarting, f.load(t, d.ID()).Status())
}

// A Run sent to a worker connected since before its start-by time, which the
// worker did not answer, is the worker's fault, not continuo's: it fails
// worker_offline, which uses the task's retry budget, with a Stop of it.
func TestFailUnansweredRuns_ASentRunAConnectedWorkerLeftUnansweredFailsWorkerOffline(t *testing.T) {
	f := newFixture(t)
	_, err := f.db.Exec(`UPDATE worker_connections SET connected_since = now() - interval '5 minutes'
		WHERE tenant_id = $1 AND worker_id = $2`, acme.TenantID, acme.WorkerID)
	require.NoError(t, err)
	d := f.unanswered(t, 31*time.Second)
	f.sendRun(t, d)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	reports := f.reports(t)
	require.Len(t, reports, 1)
	assert.Equal(t, string(pkgmodel.FailureReasonWorkerOffline), reports[0].FailureReason)
	assert.Contains(t, reports[0].ErrorMessage, "did not answer the Run sent to it")
	assert.Equal(t, []uuid.UUID{d.ID()}, f.stopIntents(t))
}

// An attempt whose Run intent another transaction holds (the instance holding
// the worker's lease is numbering it) is skipped, and judged at a later pass.
func TestFailUnansweredRuns_SkipsARunBeingNumbered(t *testing.T) {
	f := newFixture(t)
	f.goOffline(t)
	d := f.unanswered(t, 31*time.Second)
	tx, err := f.db.Beginx()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec(`SELECT id FROM worker_intents WHERE deployment_id = $1 AND kind = 'run' FOR UPDATE`, d.ID())
	require.NoError(t, err)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Zero(t, failed)
	require.NoError(t, tx.Rollback())

	failed, err = f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)
}

// refusingOutbox refuses the report of one task, as a failed write would.
type refusingOutbox struct {
	outbox.Repository
	task uuid.UUID
}

func (o refusingOutbox) Create(ctx context.Context, e *outbox.Entry) error {
	if e.AggregateID == o.task {
		return errors.New("the outbox refuses this report")
	}
	return o.Repository.Create(ctx, e)
}

// refusingUoW is a Postgres unit of work whose outbox refuses one task's
// report.
type refusingUoW struct {
	uow.UnitOfWork
	task uuid.UUID
}

func (u refusingUoW) OutboxRepo() outbox.Repository {
	return refusingOutbox{Repository: u.UnitOfWork.OutboxRepo(), task: u.task}
}

// An attempt that cannot be failed (here its report cannot be written) keeps
// no other from failing on time: each attempt is failed in a transaction of
// its own, the failure is returned, and the attempt is left for the next pass.
func TestFailUnansweredRuns_AnAttemptThatCannotFailKeepsNoOtherWaiting(t *testing.T) {
	f := newFixture(t)
	f.goOffline(t)
	broken := f.unanswered(t, 31*time.Second)
	healthy := f.unanswered(t, 31*time.Second)
	svc := workerreports.New(workerreports.Deps{
		NewUoW: func() uow.UnitOfWork {
			return refusingUoW{UnitOfWork: postgres.NewPostgresUnitOfWork(f.db, logger()), task: uuid.MustParse(broken.Command().TaskID)}
		},
		StopMetrics: f.stops, Intents: f.notified, Logger: logger(), ErrorMessageMaxLen: 2000,
	})

	failed, err := svc.FailUnansweredRuns(context.Background())

	require.Error(t, err)
	assert.Contains(t, err.Error(), broken.ID().String())
	assert.Equal(t, 1, failed)
	assert.Equal(t, model.StatusDone, f.load(t, healthy.ID()).Status())
	assert.Equal(t, model.StatusStarting, f.load(t, broken.ID()).Status(), "its transaction rolled back")
	assert.Empty(t, f.runIntent(t, broken), "its Run is not withdrawn")
}
