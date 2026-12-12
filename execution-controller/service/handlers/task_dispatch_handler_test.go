package handlers_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noStops is a ports.StopMetrics that counts nothing.
type noStops struct{}

func (noStops) AttemptStopped() {}

// countedStops is a ports.StopMetrics that counts the attempts reported
// stopped.
type countedStops struct{ stopped int }

func (c *countedStops) AttemptStopped() { c.stopped++ }

// quietLogger logs errors only.
// testStartTimeout is the start timeout the handlers under test give a Run.
const testStartTimeout = 2 * time.Minute

// assertStartByIsTheStartTimeoutAfter checks that d's start-by time is the
// start timeout after a moment between before and after: the latest a Run
// written before the rebuild could let the worker create its Job.
func assertStartByIsTheStartTimeoutAfter(t *testing.T, d *model.Deployment, before, after time.Time) {
	t.Helper()
	require.NotNil(t, d.StartBy())
	assert.False(t, d.StartBy().Before(before.Add(testStartTimeout)), "start-by %s, rebuilt after %s", d.StartBy(), before)
	assert.False(t, d.StartBy().After(after.Add(testStartTimeout)), "start-by %s, rebuilt before %s", d.StartBy(), after)
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// recordingOutbox keeps every outbox entry written.
type recordingOutbox struct {
	outbox.Repository
	created []*outbox.Entry
}

func (r *recordingOutbox) Create(_ context.Context, e *outbox.Entry) error {
	r.created = append(r.created, e)
	return nil
}

// A new attempt delivered to two replicas at once: the delivery whose insert
// loses the race answers with the report the winner stored. It writes exactly
// that report, no queued report of its own, and stores no deployment of its
// own, so the dispatcher hands no second Run to the worker.
func TestTaskDispatch_ALostInsertRaceResendsTheStoredReport(t *testing.T) {
	evt := events.TaskDispatch{TenantID: "default", RunID: uuid.New(), TaskID: uuid.New(), Attempt: 0,
		KnownStatus: pkgmodel.AttemptStatusDispatched, ScheduleName: "daily", ProjectName: "svc", SchemaName: "sch",
		TableName: "tbl", NodeType: "dbt-model", Operation: "run", ImageTag: "svc:1",
		JobName: "svc-sch-tbl-7f3e1a2b", TimeoutSeconds: 3600}
	cmd := evt.Command()
	accepted := time.Date(2026, 10, 22, 9, 0, 0, 0, time.UTC)
	started := accepted.Add(time.Minute)
	winner := model.NewDeployment(cmd, nil, accepted)
	winner.Observe(model.AttemptFacts{StartedAt: &started})
	winner.RecordReport(winner.ReportOf(pkgmodel.AttemptStatusRunning, ""))
	key := attemptKey(cmd.TaskID, cmd.Attempt)
	repo := &stubDeploymentsRepo{storedByRace: map[string]*model.Deployment{key: winner}}
	out := &recordingOutbox{}
	u := newFakeUoW(repo, &recordingCancelledRepo{})
	u.Outbox = out

	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger()).Handle(context.Background(), u, evt, uuid.New()))

	require.Len(t, out.created, 1, "exactly one report is written")
	want, err := json.Marshal(serialization.ReportFromDomain(cmd, *winner.LastReport()))
	require.NoError(t, err)
	_, report, err := outbox.UnwrapTenant(out.created[0].Payload)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(report), "the report the winner stored")
	assert.Equal(t, 1, repo.addAttempts, "the attempt was offered once")
	assert.Equal(t, map[string]*model.Deployment{key: winner}, repo.stored,
		"only the winner's deployment is stored, so no second Run is handed to the worker")
	assert.Empty(t, repo.added)
}

// acknowledgedDispatch is a question from run-controller about attempt 1 of a
// Python node's task it knows as running: an attempt the tenant's worker runs.
func acknowledgedDispatch() events.TaskDispatch {
	return events.TaskDispatch{TenantID: "default", RunID: uuid.New(), TaskID: uuid.New(), Attempt: 1,
		KnownStatus: pkgmodel.AttemptStatusRunning, ScheduleName: "daily", ProjectName: "svc", SchemaName: "sch",
		TableName: "tbl", NodeType: "python-node", Operation: "run", ImageTag: "svc:1",
		JobName: "svc-sch-tbl-7f3e1a2b-r1", TimeoutSeconds: 3600}
}

// acknowledgedWorkerDispatch is the same question about a dbt model's task,
// another attempt the tenant's worker runs.
func acknowledgedWorkerDispatch() events.TaskDispatch {
	evt := acknowledgedDispatch()
	evt.NodeType = "dbt-model"
	return evt
}

// A question about an acknowledged attempt that execution-controller holds no
// record of is answered by the tenant's worker, which runs every Job: the
// attempt's record is rebuilt waiting for the worker's answer, and a Claim of
// it is written for the tenant's worker in the same transaction: the worker
// answers with the attempt's progress and exit record, or says it holds
// nothing of it. Every kind of task runs on the worker: a dbt task and each
// Python kind.
func TestTaskDispatch_AnAcknowledgedAttemptOfTheWorkerIsClaimedFromIt(t *testing.T) {
	for _, nodeType := range []string{"dbt-model", "python-node", "python-csv", "python-api"} {
		t.Run(nodeType, func(t *testing.T) {
			evt := acknowledgedWorkerDispatch()
			evt.NodeType = nodeType
			repo := &stubDeploymentsRepo{}
			out := &recordingOutbox{}
			intents := &recordingIntents{worker: "worker-1"}
			notified := &notifiedIntents{}
			u := newFakeUoW(repo, &recordingCancelledRepo{})
			u.Outbox, u.WorkerIntents = out, intents
			h := handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger(), handlers.WithIntentNotifier(notified))

			require.NoError(t, u.Begin(context.Background()))
			before := time.Now()
			require.NoError(t, h.Handle(context.Background(), u, evt, uuid.New()))
			after := time.Now()
			assert.Empty(t, notified.workers, "the instances hear of the Claim once the transaction commits")
			require.NoError(t, u.Commit())

			stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
			require.NotNil(t, stored)
			assert.Equal(t, model.StatusStarting, stored.Status(), "it waits for the worker's answer, holding its Job capacity")
			assert.Equal(t, "worker-1", stored.WorkerID())
			assert.Equal(t, model.AttemptID(evt.TaskID.String(), 1), stored.ID(),
				"the record carries the id the Run intent gave the attempt's Job, which the worker's notes name")
			assert.True(t, stored.AwaitsWorkerAcceptance())
			assertStartByIsTheStartTimeoutAfter(t, stored, before, after)
			assert.Equal(t, evt.TimeoutSeconds, stored.Command().TimeoutSeconds, "its Job's deadline is read from the dispatch's timeout")
			assert.Equal(t, []uuid.UUID{stored.ID()}, intents.claims)
			assert.Equal(t, []workerconn.Identity{{TenantID: "default", WorkerID: "worker-1"}}, notified.workers)
			require.Len(t, out.created, 1)
			assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
		})
	}
}

// A tenant with no worker has nothing a Claim could ask: no attempt of it can
// exist, so the acknowledged attempt is reported lost at once.
func TestTaskDispatch_AnAcknowledgedAttemptOfATenantWithNoWorkerIsLost(t *testing.T) {
	evt := acknowledgedWorkerDispatch()
	repo := &stubDeploymentsRepo{}
	out := &recordingOutbox{}
	intents := &recordingIntents{}
	u := newFakeUoW(repo, &recordingCancelledRepo{})
	u.Outbox, u.WorkerIntents = out, intents

	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger()).
		Handle(context.Background(), u, evt, uuid.New()))

	stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
	require.NotNil(t, stored)
	assert.Equal(t, model.StatusFailed, stored.Status())
	assert.Equal(t, pkgmodel.FailureReasonAttemptLost, stored.Facts().Reason)
	assert.Empty(t, intents.claims)
	require.Len(t, out.created, 1)
	report := decodeReport(t, out.created[0])
	assert.Equal(t, "attempt_lost", report["failure_reason"])
	assert.Equal(t, "infra", report["failure_class"])
}

// A new dispatch, one run-controller knows as dispatched, is stored pending
// and reported queued, for the dispatcher to hand to the worker: only a
// question about an acknowledged attempt is claimed.
func TestTaskDispatch_ANewDispatchIsQueuedAndNotClaimed(t *testing.T) {
	evt := acknowledgedWorkerDispatch()
	evt.KnownStatus = pkgmodel.AttemptStatusDispatched
	repo := &stubDeploymentsRepo{}
	out := &recordingOutbox{}
	intents := &recordingIntents{worker: "worker-1"}
	u := newFakeUoW(repo, &recordingCancelledRepo{})
	u.Outbox, u.WorkerIntents = out, intents

	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger()).
		Handle(context.Background(), u, evt, uuid.New()))

	stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
	require.NotNil(t, stored)
	assert.Equal(t, model.StatusPending, stored.Status())
	assert.False(t, stored.RunsOnWorker(), "the dispatcher hands it to the worker")
	assert.Empty(t, intents.claims)
	require.Len(t, out.created, 1)
	assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
}

// decodeReport decodes the task.status.updated:v1 payload of an outbox entry.
func decodeReport(t *testing.T, e *outbox.Entry) map[string]any {
	t.Helper()
	_, payload, err := outbox.UnwrapTenant(e.Payload)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(payload, &m))
	return m
}

// A dispatch of a fenced run of which no record is held, that run-controller
// knows as dispatched, or in a status that is not acknowledged, or whose
// tenant has no worker, is stored done with the outcome stopped and reported
// stopped: no Run of the attempt was written, or no worker could have run it.
// The dispatch holds the run before it reads the fence, no worker is asked
// anything, and the stop is counted once the transaction commits.
func TestTaskDispatch_AFencedRunsAttemptWithNoRecordIsStoredStopped(t *testing.T) {
	for name, c := range map[string]struct {
		known  pkgmodel.AttemptStatus
		worker string
	}{
		"dispatched":                   {pkgmodel.AttemptStatusDispatched, "worker-1"},
		"acknowledged, with no worker": {pkgmodel.AttemptStatusRunning, ""},
		"of a status that cannot run":  {pkgmodel.AttemptStatusSucceeded, "worker-1"},
		"of no status":                 {"", "worker-1"},
	} {
		t.Run(name, func(t *testing.T) {
			evt := acknowledgedWorkerDispatch()
			evt.KnownStatus = c.known
			repo := &stubDeploymentsRepo{}
			out := &recordingOutbox{}
			intents := &recordingIntents{worker: c.worker}
			cancelled := &recordingCancelledRepo{fenced: true}
			stops := &countedStops{}
			u := newFakeUoW(repo, cancelled)
			u.Outbox, u.WorkerIntents = out, intents
			h := handlers.NewTaskDispatchHandler(fakeResolver{}, stops, false, testStartTimeout, quietLogger())

			require.NoError(t, u.Begin(context.Background()))
			require.NoError(t, h.Handle(context.Background(), u, evt, uuid.New()))
			assert.Zero(t, stops.stopped, "the stop is counted once the transaction commits")
			require.NoError(t, u.Commit())

			stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
			require.NotNil(t, stored)
			assert.Equal(t, model.StatusDone, stored.Status())
			assert.Equal(t, model.OutcomeStopped, stored.Outcome())
			assert.NotNil(t, stored.Facts().StopRequestedAt)
			assert.False(t, stored.RunsOnWorker())
			assert.Empty(t, intents.claims, "no worker is asked about the attempt")
			assert.Empty(t, intents.stopRuns)
			require.Len(t, out.created, 1)
			report := decodeReport(t, out.created[0])
			assert.Equal(t, "stopped", report["status"])
			assert.Empty(t, report["failure_reason"])
			assert.Equal(t, []string{"dispatch"}, cancelled.holds, "the dispatch held the run before it read the fence")
			assert.Equal(t, 1, stops.stopped)
		})
	}
}

// A dispatch of a fenced run's attempt run-controller knows as acknowledged,
// of which no record is held, of a tenant with a worker: the attempt may run
// on that worker, its record lost, so it is rebuilt terminating on the worker
// and named in a StopRun of its run, as the run's cancel names such an
// attempt, and reported queued; only the worker's answer, its exit record or
// unknown_attempt, settles it stopped. Every instance hears of the StopRun
// once the transaction commits.
func TestTaskDispatch_AFencedRunsAcknowledgedAttemptWithNoRecordIsStoppedOnItsWorker(t *testing.T) {
	for _, known := range []pkgmodel.AttemptStatus{pkgmodel.AttemptStatusQueued, pkgmodel.AttemptStatusRunning} {
		t.Run(string(known), func(t *testing.T) {
			evt := acknowledgedWorkerDispatch()
			evt.KnownStatus = known
			repo := &stubDeploymentsRepo{}
			out := &recordingOutbox{}
			intents := &recordingIntents{worker: "worker-1"}
			notified := &notifiedIntents{}
			stops := &countedStops{}
			u := newFakeUoW(repo, &recordingCancelledRepo{fenced: true})
			u.Outbox, u.WorkerIntents = out, intents
			h := handlers.NewTaskDispatchHandler(fakeResolver{}, stops, false, testStartTimeout, quietLogger(), handlers.WithIntentNotifier(notified))

			require.NoError(t, u.Begin(context.Background()))
			before := time.Now()
			require.NoError(t, h.Handle(context.Background(), u, evt, uuid.New()))
			after := time.Now()
			require.NoError(t, u.Commit())

			stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
			require.NotNil(t, stored)
			assert.Equal(t, model.StatusTerminating, stored.Status(), "it waits for the worker's answer, holding its Job capacity")
			assert.Equal(t, "worker-1", stored.WorkerID())
			assert.NotNil(t, stored.Facts().StopRequestedAt)
			assertStartByIsTheStartTimeoutAfter(t, stored, before, after)
			assert.Equal(t, map[uuid.UUID][]uuid.UUID{evt.RunID: {stored.ID()}}, intents.stopRuns)
			assert.Equal(t, []workerconn.Identity{{TenantID: "default", WorkerID: "worker-1"}}, notified.workers)
			require.Len(t, out.created, 1)
			assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
			assert.Zero(t, stops.stopped, "it is counted once the worker's answer stops it")
		})
	}
}

// A repeated dispatch of an attempt whose record is held is answered with the
// attempt's last report even when its run is fenced: the fence is read only
// for an attempt the dispatch may store, and the cancel stops the held row
// itself.
func TestTaskDispatch_AHeldAttemptOfAFencedRunResendsItsLastReport(t *testing.T) {
	evt := acknowledgedWorkerDispatch()
	held := model.NewDeployment(evt.Command(), nil, time.Now().Add(-time.Minute))
	held.RecordReport(held.ReportOf(pkgmodel.AttemptStatusQueued, ""))
	repo := &stubDeploymentsRepo{stored: map[string]*model.Deployment{attemptKey(evt.TaskID.String(), 1): held}}
	out := &recordingOutbox{}
	cancelled := &recordingCancelledRepo{fenced: true}
	u := newFakeUoW(repo, cancelled)
	u.Outbox = out

	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger()).
		Handle(context.Background(), u, evt, uuid.New()))

	assert.Zero(t, repo.addAttempts, "nothing new is stored")
	assert.Empty(t, cancelled.holds, "the fence is not read for a held attempt")
	assert.Equal(t, model.StatusPending, held.Status())
	require.Len(t, out.created, 1)
	assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
}

// The tenant of a dispatch is kept on the attempt's record, and the report
// the dispatch is answered with is stored under it.
func TestTaskDispatch_StoresTheDispatchsTenant(t *testing.T) {
	evt := acknowledgedDispatch()
	evt.KnownStatus = pkgmodel.AttemptStatusDispatched
	evt.TenantID = "acme"
	repo := &stubDeploymentsRepo{}
	out := &recordingOutbox{}
	u := newFakeUoW(repo, &recordingCancelledRepo{})
	u.Outbox = out

	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, false, testStartTimeout, quietLogger()).Handle(context.Background(), u, evt, uuid.New()))

	stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
	require.NotNil(t, stored)
	assert.Equal(t, "acme", stored.Command().TenantID)
	assert.Equal(t, "acme", stored.TenantID())
	require.Len(t, out.created, 1)
	tenantID, _, err := outbox.UnwrapTenant(out.created[0].Payload)
	require.NoError(t, err)
	assert.Equal(t, "acme", tenantID, "the report is stored under the dispatch's tenant")
}

// fullRefreshDispatch is a new dispatch of a full refresh of a node of
// nodeType in the finance project.
func fullRefreshDispatch(nodeType pkgmodel.NodeType) events.TaskDispatch {
	evt := acknowledgedDispatch()
	evt.KnownStatus = pkgmodel.AttemptStatusDispatched
	evt.ProjectName, evt.NodeType, evt.Operation = "finance", string(nodeType), string(pkgmodel.OperationFullRefresh)
	return evt
}

// A new full refresh whose dbt-commands block defines no such command can
// never run: with no record of it, no Run of the attempt was written, so it
// is recorded failed with the reason that names the missing command, before
// any Run is handed to the worker.
func TestTaskDispatchHandler_RefusesAFullRefreshWhoseBlockLacksTheCommand(t *testing.T) {
	undefined := fakeResolver{blocks: map[string]bool{"finance/dbt-seed": false, "finance/dbt-model": false}}
	for nodeType, want := range map[pkgmodel.NodeType]struct {
		reason  pkgmodel.FailureReason
		message string
	}{
		pkgmodel.NodeTypeDbtSeed:  {pkgmodel.FailureReasonSeedFullRefreshUndefined, "dbt-commands projects.finance defines no seed_full_refresh command"},
		pkgmodel.NodeTypeDbtModel: {pkgmodel.FailureReasonFullRefreshUndefined, "dbt-commands projects.finance defines no full_refresh command"},
	} {
		t.Run(string(nodeType), func(t *testing.T) {
			evt := fullRefreshDispatch(nodeType)
			repo := &stubDeploymentsRepo{}
			out := &recordingOutbox{}
			u := newFakeUoW(repo, &recordingCancelledRepo{})
			u.Outbox = out

			require.NoError(t, handlers.NewTaskDispatchHandler(undefined, noStops{}, false, testStartTimeout, quietLogger()).Handle(context.Background(), u, evt, uuid.New()))

			d := repo.stored[attemptKey(evt.TaskID.String(), evt.Attempt)]
			require.NotNil(t, d)
			assert.Equal(t, model.StatusFailed, d.Status(), "nothing is handed to the worker")
			assert.Equal(t, want.reason, d.Facts().Reason)
			require.Len(t, out.created, 1)
			report := decodeReport(t, out.created[0])
			assert.Equal(t, "failed", report["status"])
			assert.Equal(t, "invalid", report["failure_class"])
			assert.Equal(t, string(want.reason), report["failure_reason"])
			assert.Equal(t, want.message, report["error_message"])
		})
	}
}

// A full refresh whose block defines the command, and a run whose block
// lacks a full refresh command, are queued for the worker.
func TestTaskDispatchHandler_QueuesAFullRefreshWhoseBlockDefinesTheCommand(t *testing.T) {
	for name, c := range map[string]struct {
		evt      events.TaskDispatch
		resolver fakeResolver
	}{
		"a defined seed full refresh": {fullRefreshDispatch(pkgmodel.NodeTypeDbtSeed), fakeResolver{}},
		"a seed run": {func() events.TaskDispatch {
			evt := fullRefreshDispatch(pkgmodel.NodeTypeDbtSeed)
			evt.Operation = string(pkgmodel.OperationRun)
			return evt
		}(), fakeResolver{blocks: map[string]bool{"finance/dbt-seed": false}}},
	} {
		t.Run(name, func(t *testing.T) {
			repo := &stubDeploymentsRepo{}
			out := &recordingOutbox{}
			u := newFakeUoW(repo, &recordingCancelledRepo{})
			u.Outbox = out

			require.NoError(t, handlers.NewTaskDispatchHandler(c.resolver, noStops{}, false, testStartTimeout, quietLogger()).Handle(context.Background(), u, c.evt, uuid.New()))

			require.Len(t, out.created, 1)
			assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
		})
	}
}

// A full refresh whose block no longer defines the command, which
// run-controller knows as acknowledged and execution-controller holds no
// record of, is claimed from the tenant's worker rather than refused: its
// Job may run on the worker, made while the block defined the command, and
// refusing it would end the task while its pod may still write the table.
func TestTaskDispatchHandler_AnAcknowledgedFullRefreshTheBlockNoLongerDefinesIsClaimed(t *testing.T) {
	evt := fullRefreshDispatch(pkgmodel.NodeTypeDbtModel)
	evt.KnownStatus = pkgmodel.AttemptStatusRunning
	repo := &stubDeploymentsRepo{}
	out := &recordingOutbox{}
	intents := &recordingIntents{worker: "worker-1"}
	u := newFakeUoW(repo, &recordingCancelledRepo{})
	u.Outbox, u.WorkerIntents = out, intents
	undefined := fakeResolver{blocks: map[string]bool{"finance/dbt-model": false}}

	require.NoError(t, handlers.NewTaskDispatchHandler(undefined, noStops{}, false, testStartTimeout, quietLogger()).Handle(context.Background(), u, evt, uuid.New()))

	stored := repo.stored[attemptKey(evt.TaskID.String(), evt.Attempt)]
	require.NotNil(t, stored)
	assert.Equal(t, model.StatusStarting, stored.Status(), "the record is rebuilt waiting for the worker's answer")
	assert.Equal(t, "worker-1", stored.WorkerID())
	assert.Empty(t, stored.Facts().Reason)
	assert.Equal(t, []uuid.UUID{stored.ID()}, intents.claims)
	require.Len(t, out.created, 1)
	assert.Equal(t, "queued", decodeReport(t, out.created[0])["status"])
}

// On an install that gives seed tasks the seed load macro, a seed's load is
// stored marked for it, so the recipe written for the attempt, now or after a
// restart, gets the macro; on any other install, or for a test of the seed,
// it is stored unmarked.
func TestTaskDispatchHandler_MarksASeedsLoadForTheSeedLoadMacroOfTheInstall(t *testing.T) {
	for _, c := range []struct {
		name      string
		installed bool
		operation pkgmodel.Operation
		want      bool
	}{
		{"a load on an install with the macro", true, pkgmodel.OperationRun, true},
		{"a full refresh on an install with the macro", true, pkgmodel.OperationFullRefresh, true},
		{"a test on an install with the macro", true, pkgmodel.OperationTest, false},
		{"a load on an install without it", false, pkgmodel.OperationRun, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			evt := acknowledgedDispatch()
			evt.KnownStatus = pkgmodel.AttemptStatusDispatched
			evt.NodeType, evt.Operation = string(pkgmodel.NodeTypeDbtSeed), string(c.operation)
			repo := &stubDeploymentsRepo{}
			u := newFakeUoW(repo, &recordingCancelledRepo{})
			u.Outbox = &recordingOutbox{}

			require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, noStops{}, c.installed, testStartTimeout, quietLogger()).
				Handle(context.Background(), u, evt, uuid.New()))

			stored := repo.stored[attemptKey(evt.TaskID.String(), 1)]
			require.NotNil(t, stored)
			assert.Equal(t, c.want, stored.Command().SeedLoadMacro)
		})
	}
}
