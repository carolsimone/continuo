//go:build integration

package handlers_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stopCounter is a ports.StopMetrics that counts the attempts reported
// stopped.
type stopCounter struct {
	mu      sync.Mutex
	stopped int
}

func (c *stopCounter) AttemptStopped() { c.mu.Lock(); c.stopped++; c.mu.Unlock() }

// fenceFlow drives the fence of one run against the execution-controller test database.
type fenceFlow struct {
	t       *testing.T
	db      *sqlx.DB
	logger  *slog.Logger
	repo    repository.DeploymentRepository
	runID   uuid.UUID
	now     time.Time
	metrics *stopCounter
	// notified counts the notifications of new intents.
	notified *notifications
}

// notifications counts the workers told of a new intent.
type notifications struct {
	mu sync.Mutex
	n  int
}

func (n *notifications) Notify(context.Context, workerconn.Identity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.n++
	return nil
}

func (n *notifications) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.n
}

func newFenceFlow(t *testing.T) *fenceFlow {
	t.Helper()
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &fenceFlow{t: t, db: db, logger: logger, repo: postgres.NewDeploymentsRepository(db, logger),
		runID: uuid.New(), now: time.Now().UTC().Truncate(time.Microsecond), metrics: &stopCounter{},
		notified: &notifications{}}
}

// command is attempt attempt of a new task of the run.
func (f *fenceFlow) command(attempt int) command.DeployTask {
	taskID := uuid.NewString()
	return command.DeployTask{TenantID: "default", TaskID: taskID, RunID: f.runID.String(), ScheduleName: "daily",
		ProjectName: "dbt", SchemaName: "public", TableName: "t" + taskID[:8],
		JobName: "dbt-public-t" + taskID[:8] + "-" + f.runID.String()[:8], NodeType: "dbt-model",
		ImageTag: "sha-abc", Operation: "run", Attempt: attempt, TimeoutSeconds: 3600}
}

// attempt stores attempt 0 of a new task of the run, moved to status. A
// started attempt (starting, running or terminating) runs on the worker
// "worker", which accepted its Run; a terminating one was asked to stop a
// minute ago.
func (f *fenceFlow) attempt(status model.Status) *model.Deployment {
	f.t.Helper()
	ctx := context.Background()
	d := model.NewDeployment(f.command(0), nil, f.now.Add(-time.Minute))
	d.RecordReport(d.ReportOf(pkgmodel.AttemptStatusQueued, ""))
	added, err := f.repo.AddAttempt(ctx, d)
	require.NoError(f.t, err)
	require.True(f.t, added)
	handed := func() error { return handToWorker(d, f.now.Add(-30*time.Second)) }
	steps := map[model.Status][]func() error{
		model.StatusPending:  nil,
		model.StatusReserved: {d.Reserve},
		model.StatusStarting: {d.Reserve, handed},
		model.StatusRunning:  {d.Reserve, handed, func() error { _, err := d.MarkRunning(); return err }},
		model.StatusTerminating: {d.Reserve, handed, func() error {
			err := d.Stop(f.now.Add(-time.Minute))
			return err
		}},
	}
	for _, step := range steps[status] {
		require.NoError(f.t, step())
	}
	require.NoError(f.t, f.repo.Save(ctx, d))
	return d
}

// earlierAttempt stores attempt 0 of a new task of the run in status, a
// started status, with no worker: an attempt whose Job an earlier
// execution-controller created itself.
func (f *fenceFlow) earlierAttempt(status model.Status) *model.Deployment {
	f.t.Helper()
	d := f.attempt(model.StatusReserved)
	_, err := f.db.Exec(`UPDATE deployments SET status = $2, deployed_at = $3 WHERE id = $1`, d.ID(), status, f.now.Add(-time.Minute))
	require.NoError(f.t, err)
	return f.reload(d.Command().TaskID, 0)
}

func (f *fenceFlow) handler() *handlers.RunCancelledHandler {
	return handlers.NewRunCancelledHandler(f.metrics, f.logger, f.notified, testStartTimeout)
}

func (f *fenceFlow) event(attempts ...events.AttemptRef) events.RunCancelled {
	return events.RunCancelled{TenantID: "default", RunID: f.runID, CancelledBy: "alice", Reason: "wrong window", Attempts: attempts}
}

// cancel applies evt in one transaction and commits it.
func (f *fenceFlow) cancel(h *handlers.RunCancelledHandler, evt events.RunCancelled) {
	f.t.Helper()
	ctx := context.Background()
	u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
	require.NoError(f.t, u.Begin(ctx))
	if err := h.Handle(ctx, u, evt, uuid.Nil); err != nil {
		_ = u.Rollback()
		require.NoError(f.t, err)
	}
	require.NoError(f.t, u.Commit())
}

func (f *fenceFlow) reload(taskID string, attempt int) *model.Deployment {
	f.t.Helper()
	d, found, err := f.repo.LoadByTaskAttempt(context.Background(), taskID, attempt)
	require.NoError(f.t, err)
	require.True(f.t, found, "attempt %d of task %s is stored", attempt, taskID)
	return d
}

// reports are the task.status.updated:v1 payloads written for taskID, oldest first.
func (f *fenceFlow) reports(taskID string) []pkgevents.TaskStatusReport {
	f.t.Helper()
	var payloads [][]byte
	require.NoError(f.t, f.db.Select(&payloads, `SELECT payload FROM execution_outbox
		WHERE aggregate_id = $1 AND stream_name = $2 ORDER BY created_at, id`, taskID, streams.TaskStatusUpdatedV1))
	out := make([]pkgevents.TaskStatusReport, 0, len(payloads))
	for _, stored := range payloads {
		_, p, err := outbox.UnwrapTenant(stored)
		require.NoError(f.t, err)
		var r pkgevents.TaskStatusReport
		require.NoError(f.t, json.Unmarshal(p, &r))
		out = append(out, r)
	}
	return out
}

func (f *fenceFlow) fenced() bool {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.Get(&n, `SELECT count(*) FROM cancelled_runs WHERE run_id = $1`, f.runID))
	return n == 1
}

// intents counts the worker intents written, of any kind.
func (f *fenceFlow) intents() int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.Get(&n, `SELECT count(*) FROM worker_intents`))
	return n
}

// A row that waits for its launch, pending or reserved, ends done with the
// outcome stopped, and its stopped report commits with the fence: no Run of
// it was written, so no Job of it exists, and no worker is asked anything.
func TestRunCancelled_EndsPendingRowsAndReportsThemStopped(t *testing.T) {
	f := newFenceFlow(t)
	pending, reserved := f.attempt(model.StatusPending), f.attempt(model.StatusReserved)

	f.cancel(f.handler(), f.event())

	assert.True(t, f.fenced())
	for _, d := range []*model.Deployment{pending, reserved} {
		got := f.reload(d.Command().TaskID, 0)
		assert.Equal(t, model.StatusDone, got.Status())
		assert.Equal(t, model.OutcomeStopped, got.Outcome())
		assert.NotNil(t, got.Facts().StopRequestedAt)
		assert.Nil(t, got.DeployedAt())
		reps := f.reports(d.Command().TaskID)
		require.Len(t, reps, 1)
		assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
		assert.Empty(t, reps[0].FailureReason)
	}
	assert.Equal(t, 2, f.metrics.stopped)
	assert.Zero(t, f.intents(), "no intent is written for an attempt no worker holds")
	assert.Zero(t, f.notified.count())
}

// A started attempt of the worker, starting or running, moves to terminating
// with the stop recorded; it is reported only once the worker answers. A
// terminating attempt keeps the time of the stop first asked for. Another
// run's attempt is left alone.
func TestRunCancelled_MovesStartedAttemptsOfTheWorkerToTerminating(t *testing.T) {
	f := newFenceFlow(t)
	starting, running, terminating := f.attempt(model.StatusStarting), f.attempt(model.StatusRunning), f.attempt(model.StatusTerminating)
	firstStop := *f.reload(terminating.Command().TaskID, 0).Facts().StopRequestedAt
	mine := f.runID
	f.runID = uuid.New()
	untouched := f.attempt(model.StatusRunning)
	f.runID = mine

	f.cancel(f.handler(), f.event())

	for _, d := range []*model.Deployment{starting, running, terminating} {
		got := f.reload(d.Command().TaskID, 0)
		assert.Equal(t, model.StatusTerminating, got.Status())
		assert.Equal(t, "worker", got.WorkerID())
		assert.NotNil(t, got.Facts().StopRequestedAt)
		assert.False(t, got.HasOutcome())
		assert.Empty(t, f.reports(d.Command().TaskID), "reported once the worker answers")
	}
	assert.True(t, firstStop.Equal(*f.reload(terminating.Command().TaskID, 0).Facts().StopRequestedAt),
		"the first stop's time stands")
	assert.Equal(t, model.StatusRunning, f.reload(untouched.Command().TaskID, 0).Status(), "another run's row is untouched")
	assert.Zero(t, f.metrics.stopped)
}

// A started attempt no worker holds (one whose Job an earlier
// execution-controller created itself) moves to terminating with the stop
// recorded, and nothing else is written: no report, no intent, since no
// worker is known to ask. The pass that claims such attempts asks the
// tenant's worker to stop it.
func TestRunCancelled_MovesAStartedAttemptNoWorkerHoldsToTerminating(t *testing.T) {
	f := newFenceFlow(t)
	starting, running := f.earlierAttempt(model.StatusStarting), f.earlierAttempt(model.StatusRunning)

	f.cancel(f.handler(), f.event())

	for _, d := range []*model.Deployment{starting, running} {
		got := f.reload(d.Command().TaskID, 0)
		assert.Equal(t, model.StatusTerminating, got.Status())
		assert.False(t, got.RunsOnWorker())
		assert.NotNil(t, got.Facts().StopRequestedAt)
		assert.False(t, got.HasOutcome())
		assert.Empty(t, f.reports(d.Command().TaskID))
	}
	assert.Zero(t, f.intents())
	assert.Zero(t, f.notified.count())
	assert.Zero(t, f.metrics.stopped)
}

// blockingRecipes writes a one-container recipe named after the Job once
// release closes, announcing on entered that the launch holds the row.
type blockingRecipes struct {
	entered chan struct{}
	release chan struct{}
	calls   int
}

func (b *blockingRecipes) TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error) {
	b.calls++
	close(b.entered)
	<-b.release
	return workerconn.RunPlan{Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: spec.JobName}}}, nil
}

func (b *blockingRecipes) LegRecipe(model.Mode, deploy.ValidationJobSpec) (workerconn.RunPlan, error) {
	panic("a task's attempt never asks for a leg's recipe")
}

// dispatcher launches the run's reserved rows through the worker path, with
// recipes from recipes.
func (f *fenceFlow) dispatcher(recipes *blockingRecipes) *deployer.Dispatcher {
	return deployer.NewDispatcher(f.db,
		func(exec outbox.Executor) repository.DeploymentRepository {
			return postgres.NewDeploymentsRepository(exec, f.logger)
		},
		func(exec outbox.Executor) repository.ValidationAggregateRepository {
			return postgres.NewValidationAggregateRepository(exec)
		},
		func(exec outbox.Executor) repository.AdmissionRepository {
			return postgres.NewAdmissionRepository(exec, f.logger)
		},
		func(exec outbox.Executor) repository.CancelledRunsRepository {
			return postgres.NewCancelledRunsRepository(exec)
		},
		50, f.logger, deployer.DispatcherConfig{StopMetrics: f.metrics, Worker: &deployer.WorkerPath{Recipes: recipes,
			NewIntents: func(exec outbox.Executor) repository.WorkerIntentRepository {
				return postgres.NewWorkerIntentRepository(exec)
			},
			Notifier: f.notified, StartTimeout: 15 * time.Minute}})
}

// waitForLockWaiter waits until a backend of the test database waits on a
// row lock.
func (f *fenceFlow) waitForLockWaiter() {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		require.NoError(f.t, f.db.Get(&n, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'
			  AND wait_event IN ('transactionid', 'tuple')`))
		if n > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	f.t.Fatal("no transaction waited on a row lock")
}

// A cancel that meets a launch in progress waits for the launch's row lock:
// the launch, which read no fence, hands the attempt to the worker and
// commits its Run intent, unsent; the fence then withdraws that Run, so it is
// never sent, and the attempt ends stopped and is reported stopped.
func TestRunCancelled_WaitsForALaunchThatHoldsTheRowAndWithdrawsItsRun(t *testing.T) {
	f := newFenceFlow(t)
	f.registerWorker()
	d := f.attempt(model.StatusPending)
	recipes := &blockingRecipes{entered: make(chan struct{}), release: make(chan struct{})}
	launched := make(chan error, 1)
	go func() { launched <- f.dispatcher(recipes).ProcessBatch(context.Background()) }()
	<-recipes.entered
	// A failure below must not leave the launch holding its row: the
	// database cleanup that runs after this one would wait on it.
	var release sync.Once
	t.Cleanup(func() {
		release.Do(func() { close(recipes.release) })
		if err := <-launched; err != nil {
			t.Errorf("the launch failed: %v", err)
		}
	})

	fenced := f.inTx(func(u *postgres.PostgresUnitOfWork) error {
		return f.handler().Handle(context.Background(), u, f.event(), uuid.Nil)
	})
	f.waitForLockWaiter()
	_, early := waitOrNot(fenced)
	require.False(t, early, "the fence waits for the launch's row lock")

	release.Do(func() { close(recipes.release) })
	require.NoError(t, <-fenced)

	assert.Equal(t, 1, recipes.calls, "the launch wrote the attempt's recipe")
	got := f.reload(d.Command().TaskID, 0)
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	assert.Equal(t, "worker", got.WorkerID(), "the launch handed it to the worker")
	var because *string
	require.NoError(t, f.db.Get(&because, `SELECT withdrawn_because FROM worker_intents WHERE deployment_id = $1 AND kind = 'run'`, d.ID()))
	require.NotNil(t, because, "the Run the launch wrote is withdrawn")
	assert.Equal(t, string(pkgmodel.IntentWithdrawalReasonRunCancelled), *because)
	reps := f.reports(d.Command().TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
	assert.Equal(t, 1, f.metrics.stopped)
}

// A fence that locks a reserved row before its launch ends it stopped; the
// launch, which locks with SKIP LOCKED and reads only reserved rows, finds
// nothing to launch while the fence holds the row and after it commits, so
// no Run of it is written.
func TestRunCancelled_EndsAReservedRowItLocksFirst(t *testing.T) {
	f := newFenceFlow(t)
	f.registerWorker()
	ctx := context.Background()
	d := f.attempt(model.StatusReserved)
	u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
	require.NoError(t, u.Begin(ctx))
	defer func() { _ = u.Rollback() }()
	require.NoError(t, f.handler().Handle(ctx, u, f.event(), uuid.Nil))

	tx, err := f.db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	_, err = postgres.NewAdmissionRepository(tx, f.logger).LoadReserved(ctx, d.ID())
	assert.ErrorIs(t, err, sql.ErrNoRows, "the launch skips the row the fence holds")
	require.NoError(t, tx.Rollback())

	require.NoError(t, u.Commit())
	_, err = postgres.NewAdmissionRepository(f.db, f.logger).LoadReserved(ctx, d.ID())
	assert.ErrorIs(t, err, sql.ErrNoRows, "the row is no longer reserved")
	recipes := &blockingRecipes{entered: make(chan struct{}), release: make(chan struct{})}
	require.NoError(t, f.dispatcher(recipes).ProcessBatch(ctx))
	assert.Zero(t, recipes.calls, "no recipe is written")
	assert.Zero(t, f.intents(), "no Run is written")
	got := f.reload(d.Command().TaskID, 0)
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reps := f.reports(d.Command().TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
}

func ref(cmd command.DeployTask) events.AttemptRef {
	return events.AttemptRef{TaskID: cmd.TaskID, Attempt: cmd.Attempt, JobName: cmd.JobName}
}

// An attempt the cancel names that execution-controller never received, of
// a tenant with no worker, is stored done with the outcome stopped and
// reported stopped: no Job of it can exist. A dispatch of it that arrives
// later is answered with that report.
func TestRunCancelled_StoresANamedAttemptItNeverReceivedAsStopped(t *testing.T) {
	f := newFenceFlow(t)
	cmd := f.command(1)

	f.cancel(f.handler(), f.event(ref(cmd)))

	got := f.reload(cmd.TaskID, 1)
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	assert.Nil(t, got.DeployedAt())
	assert.False(t, got.RunsOnWorker())
	reps := f.reports(cmd.TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
	assert.Equal(t, int32(1), reps[0].Attempt)
	assert.Equal(t, cmd.JobName, reps[0].JobName)
	assert.Equal(t, 1, f.metrics.stopped)
	assert.Zero(t, f.intents())
}

// The stopped report of an attempt the cancel names but execution-controller
// never received is stored and published under the tenant of the cancel.
func TestRunCancelled_AStoppedReportForANamedAttemptCarriesTheCancelsTenant(t *testing.T) {
	f := newFenceFlow(t)
	cmd := f.command(1)
	evt := f.event(ref(cmd))
	evt.TenantID = "acme"

	f.cancel(f.handler(), evt)

	got := f.reload(cmd.TaskID, 1)
	assert.Equal(t, "acme", got.TenantID(), "the record keeps the cancel's tenant")
	var column string
	require.NoError(t, f.db.Get(&column, `SELECT tenant_id FROM deployments WHERE task_id = $1`, cmd.TaskID))
	assert.Equal(t, "acme", column)
	var stored []byte
	require.NoError(t, f.db.Get(&stored, `SELECT payload FROM execution_outbox WHERE aggregate_id = $1 AND stream_name = $2`,
		cmd.TaskID, streams.TaskStatusUpdatedV1))
	tenantID, payload, err := outbox.UnwrapTenant(stored)
	require.NoError(t, err)
	assert.Equal(t, "acme", tenantID)
	var report pkgevents.TaskStatusReport
	require.NoError(t, json.Unmarshal(payload, &report))
	assert.Equal(t, pkgmodel.AttemptStatusStopped, report.Status)
}

// An attempt the cancel names that has ended is answered with its last
// report, whatever it was: run-controller is waiting for it, and the report may have
// been lost.
func TestRunCancelled_ResendsTheReportOfANamedAttemptThatEnded(t *testing.T) {
	f := newFenceFlow(t)
	ctx := context.Background()
	d := f.attempt(model.StatusRunning)
	finished := f.now.Add(-time.Second)
	exit := int32(0)
	d.Observe(model.AttemptFacts{StartedAt: &finished, FinishedAt: &finished, ExitCode: &exit})
	require.NoError(t, d.Finish("ok", f.now))
	d.RecordReport(d.ReportOf(pkgmodel.AttemptStatusSucceeded, ""))
	require.NoError(t, f.repo.Save(ctx, d))

	f.cancel(f.handler(), f.event(ref(d.Command())))

	reps := f.reports(d.Command().TaskID)
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, reps[0].Status)
	got := f.reload(d.Command().TaskID, 0)
	assert.Equal(t, "ok", got.Outcome(), "the attempt keeps how it ended")
	assert.Zero(t, f.metrics.stopped)
	assert.Zero(t, f.intents(), "no worker is asked to stop an attempt that ended")
}

// A cancel delivered again, or re-sent, changes nothing already stopped: the
// fence is one row, an ended row is not reported again unless named, and a
// terminating attempt stays terminating, unreported, until its worker
// answers.
func TestRunCancelled_IsIdempotent(t *testing.T) {
	f := newFenceFlow(t)
	pending, running := f.attempt(model.StatusPending), f.attempt(model.StatusRunning)
	h := f.handler()

	f.cancel(h, f.event())
	f.cancel(h, f.event())

	assert.True(t, f.fenced())
	assert.Len(t, f.reports(pending.Command().TaskID), 1, "the stopped report is written once")
	assert.Empty(t, f.reports(running.Command().TaskID))
	assert.Equal(t, model.StatusTerminating, f.reload(running.Command().TaskID, 0).Status())
	assert.Equal(t, 1, f.metrics.stopped)
}

// dispatchOf is run-controller's dispatch of attempt 0 of a new task of the run.
func (f *fenceFlow) dispatchOf() events.TaskDispatch {
	cmd := f.command(0)
	return events.TaskDispatch{TenantID: "default", RunID: f.runID, TaskID: uuid.MustParse(cmd.TaskID), Attempt: 0,
		KnownStatus: pkgmodel.AttemptStatusDispatched, ScheduleName: cmd.ScheduleName, ProjectName: cmd.ProjectName,
		SchemaName: cmd.SchemaName, TableName: cmd.TableName, NodeType: cmd.NodeType, Operation: cmd.Operation,
		ImageTag: cmd.ImageTag, JobName: cmd.JobName, TimeoutSeconds: cmd.TimeoutSeconds}
}

// waitForAdvisoryWaiter reports whether a backend of the test database comes
// to wait on an advisory lock within a few seconds.
func (f *fenceFlow) waitForAdvisoryWaiter() bool {
	f.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		var n int
		require.NoError(f.t, f.db.Get(&n, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = 'advisory'`))
		if n > 0 {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

// inTx runs fn in its own transaction on another connection and sends what
// it returned once the transaction committed (or fn failed).
func (f *fenceFlow) inTx(fn func(u *postgres.PostgresUnitOfWork) error) <-chan error {
	done := make(chan error, 1)
	go func() {
		ctx := context.Background()
		u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
		if err := u.Begin(ctx); err != nil {
			done <- err
			return
		}
		if err := fn(u); err != nil {
			_ = u.Rollback()
			done <- err
			return
		}
		done <- u.Commit()
	}()
	return done
}

// waitOrNot returns what done sends within 200 ms, and whether it sent.
func waitOrNot(done <-chan error) (error, bool) {
	select {
	case err := <-done:
		return err, true
	case <-time.After(200 * time.Millisecond):
		return nil, false
	}
}

// A cancel that meets a dispatch of the run whose transaction has read no
// fence and stored the attempt pending, uncommitted, waits for it: the fence
// then sees the committed row and ends it stopped, so no pending row of a
// fenced run is left for run-controller's next cancel to find.
func TestRunCancelled_WaitsForADispatchThatMayStoreAnAttemptOfTheRun(t *testing.T) {
	f := newFenceFlow(t)
	ctx := context.Background()
	evt := f.dispatchOf()
	u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
	require.NoError(t, u.Begin(ctx))
	t.Cleanup(func() { _ = u.Rollback() })
	require.NoError(t, handlers.NewTaskDispatchHandler(fakeResolver{}, f.metrics, false, testStartTimeout, f.logger).Handle(ctx, u, evt, uuid.Nil))

	fenced := f.inTx(func(fu *postgres.PostgresUnitOfWork) error {
		return f.handler().Handle(ctx, fu, f.event(), uuid.Nil)
	})
	assert.True(t, f.waitForAdvisoryWaiter(), "the fence waits for the dispatch's run lock")
	fenceErr, early := waitOrNot(fenced)
	assert.False(t, early, "the fence did not wait for the dispatch")

	require.NoError(t, u.Commit())
	if !early {
		fenceErr = <-fenced
	}
	require.NoError(t, fenceErr)

	got := f.reload(evt.TaskID.String(), 0)
	assert.Equal(t, model.StatusDone, got.Status(), "the fence ended the row the dispatch stored")
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	reps := f.reports(evt.TaskID.String())
	require.Len(t, reps, 2)
	assert.Equal(t, pkgmodel.AttemptStatusQueued, reps[0].Status)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[1].Status)
}

// A dispatch of a run whose fence is being written, uncommitted, waits for
// the fence and then meets it: the attempt is stored stopped and nothing is
// handed to the worker.
func TestTaskDispatch_WaitsForAFenceInProgressAndMeetsIt(t *testing.T) {
	f := newFenceFlow(t)
	ctx := context.Background()
	u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
	require.NoError(t, u.Begin(ctx))
	t.Cleanup(func() { _ = u.Rollback() })
	require.NoError(t, f.handler().Handle(ctx, u, f.event(), uuid.Nil))

	evt := f.dispatchOf()
	dispatched := f.inTx(func(du *postgres.PostgresUnitOfWork) error {
		return handlers.NewTaskDispatchHandler(fakeResolver{}, f.metrics, false, testStartTimeout, f.logger).Handle(ctx, du, evt, uuid.Nil)
	})
	assert.True(t, f.waitForAdvisoryWaiter(), "the dispatch waits for the fence's run lock")
	dispatchErr, early := waitOrNot(dispatched)
	assert.False(t, early, "the dispatch did not wait for the fence")

	require.NoError(t, u.Commit())
	if !early {
		dispatchErr = <-dispatched
	}
	require.NoError(t, dispatchErr)

	got := f.reload(evt.TaskID.String(), 0)
	assert.Equal(t, model.StatusDone, got.Status(), "the dispatch met the fence")
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	assert.Nil(t, got.DeployedAt())
	reps := f.reports(evt.TaskID.String())
	require.Len(t, reps, 1)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, reps[0].Status)
	assert.Equal(t, 1, f.metrics.stopped)
	assert.Zero(t, f.intents())
}

// An attempt is counted stopped once the transaction that reports it stopped
// commits: a fence that rolls back counts nothing, and its redelivery counts
// the attempt once.
func TestRunCancelled_CountsAStopOnlyOnceItCommits(t *testing.T) {
	f := newFenceFlow(t)
	ctx := context.Background()
	f.attempt(model.StatusPending)
	h := f.handler()
	u := postgres.NewPostgresUnitOfWork(f.db, f.logger)
	require.NoError(t, u.Begin(ctx))
	require.NoError(t, h.Handle(ctx, u, f.event(), uuid.Nil))
	require.NoError(t, u.Rollback())
	assert.Zero(t, f.metrics.stopped, "a rolled-back stop is not counted")

	f.cancel(h, f.event())

	assert.Equal(t, 1, f.metrics.stopped)
}
