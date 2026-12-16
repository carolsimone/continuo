//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func repoFactory(exec outbox.Executor) repository.DeploymentRepository {
	return postgres.NewDeploymentsRepository(exec, testLogger())
}

func aggRepoFactory(exec outbox.Executor) repository.ValidationAggregateRepository {
	return postgres.NewValidationAggregateRepository(exec)
}

func admissionFactory(exec outbox.Executor) repository.AdmissionRepository {
	return postgres.NewAdmissionRepository(exec, testLogger())
}

func cancelledFactory(exec outbox.Executor) repository.CancelledRunsRepository {
	return postgres.NewCancelledRunsRepository(exec)
}

// newTestDispatcher builds a Dispatcher whose repo factories are the real
// Postgres adapters bound to the claim or launch tx, handing each attempt to
// the tenant's worker with a recipe fakeRecipes writes.
func newTestDispatcher(db *sqlx.DB, maxConcurrent int) *deployer.Dispatcher {
	return newTestDispatcherWith(db, maxConcurrent, deployer.DispatcherConfig{}, admissionFactory)
}

// newTestDispatcherWith builds a Dispatcher with an explicit config and
// admission repository factory; a config that names no worker path hands
// each attempt to the worker with a recipe fakeRecipes writes.
func newTestDispatcherWith(db *sqlx.DB, maxConcurrent int, cfg deployer.DispatcherConfig, admission deployer.AdmissionRepoFactory) *deployer.Dispatcher {
	if cfg.Worker == nil {
		cfg.Worker = workerPath(fakeRecipes{}, &recordingNotifier{})
	}
	return deployer.NewDispatcher(db, repoFactory, aggRepoFactory, admission, cancelledFactory, maxConcurrent, testLogger(), cfg)
}

// seedJob inserts a deployable pending attempt of tenant default (a valid
// command in job_params) with a chosen budget of launch tries, due one minute
// ago.
func seedJob(t *testing.T, db *sqlx.DB, maxRetries, retryCount int) uuid.UUID {
	t.Helper()
	return seedJobAt(t, db, time.Now().Add(-time.Minute), maxRetries, retryCount)
}

// seedJobAt is seedJob due at nextAttempt.
func seedJobAt(t *testing.T, db *sqlx.DB, nextAttempt time.Time, maxRetries, retryCount int) uuid.UUID {
	t.Helper()
	id := uuid.New()
	payload, err := json.Marshal(serialization.DeployTaskFromDomain(command.DeployTask{
		TaskID: uuid.New().String(), RunID: uuid.New().String(),
		ScheduleName: "daily", ProjectName: "dbt", SchemaName: "public",
		TableName: "orders", JobName: "dbt-public-orders-" + uuid.NewString()[:8], NodeType: "dbt-model",
		ImageTag: "sha-abc", Attempt: 0,
	}))
	require.NoError(t, err)
	_, err = db.Exec(
		`INSERT INTO deployments (id, task_id, run_id, job_params, max_retries, retry_count, next_attempt_at, tenant_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, 'default')`,
		id, uuid.New(), uuid.New(), payload, maxRetries, retryCount, nextAttempt)
	require.NoError(t, err)
	return id
}

// failedReport decodes the task.status.updated:v1 report the dispatcher wrote.
func failedReport(t *testing.T, db *sqlx.DB) pkgevents.TaskStatusReport {
	t.Helper()
	var payload []byte
	require.NoError(t, db.QueryRow(
		`SELECT payload FROM execution_outbox WHERE event_type = $1 LIMIT 1`, event.EventTypeTaskStatusReport).Scan(&payload))
	_, report, err := outbox.UnwrapTenant(payload)
	require.NoError(t, err)
	var got pkgevents.TaskStatusReport
	require.NoError(t, json.Unmarshal(report, &got))
	return got
}

// seedRunning inserts a deployable row already holding Job capacity.
func seedRunning(t *testing.T, db *sqlx.DB) uuid.UUID {
	t.Helper()
	id := seedJob(t, db, 3, 0)
	_, err := db.Exec(`UPDATE deployments SET status = 'running' WHERE id = $1`, id)
	require.NoError(t, err)
	return id
}

func countByStatus(t *testing.T, db *sqlx.DB, status string) int {
	t.Helper()
	var n int
	require.NoError(t, db.Get(&n, `SELECT count(*) FROM deployments WHERE status = $1`, status))
	return n
}

func countStatusOf(t *testing.T, db *sqlx.DB, id uuid.UUID) string {
	t.Helper()
	var status string
	require.NoError(t, db.Get(&status, `SELECT status FROM deployments WHERE id = $1`, id))
	return status
}

func outboxCountByType(t *testing.T, db *sqlx.DB, eventType string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM execution_outbox WHERE event_type=$1`, eventType).Scan(&n))
	return n
}

// runIntentCount is the number of Run intents written, of any worker.
func runIntentCount(t *testing.T, db *sqlx.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.Get(&n, `SELECT count(*) FROM worker_intents WHERE kind = 'run'`))
	return n
}

// hasRunIntent reports whether a Run intent of the deployment id is written.
func hasRunIntent(t *testing.T, db *sqlx.DB, id uuid.UUID) bool {
	t.Helper()
	var n int
	require.NoError(t, db.Get(&n, `SELECT count(*) FROM worker_intents WHERE kind = 'run' AND deployment_id = $1`, id))
	return n == 1
}

// dueNow makes a row rescheduled after a failed try due again.
func dueNow(t *testing.T, db *sqlx.DB, id uuid.UUID) {
	t.Helper()
	_, err := db.Exec(`UPDATE deployments SET next_attempt_at = NOW() - interval '1 minute' WHERE id = $1`, id)
	require.NoError(t, err)
}

// The error message reported for an attempt that could not be handed to the
// worker is cut to ErrorMessageMaxLen, as every failed attempt's message is.
func TestDispatcher_ACreationFailureReportsATruncatedMessage(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	seedJob(t, db, 3, 0)
	long := strings.Repeat("image_tag missing ", 10)
	refused := fakeRecipes{err: fmt.Errorf("%s: %w", long, pkgevents.ErrPermanent)}
	disp := newTestDispatcherWith(db, 50, deployer.DispatcherConfig{ErrorMessageMaxLen: 64,
		Worker: workerPath(refused, &recordingNotifier{})}, admissionFactory)

	require.NoError(t, disp.ProcessBatch(context.Background()))

	got := failedReport(t, db)
	assert.Equal(t, "malformed_dispatch", got.FailureReason)
	assert.Equal(t, long[:64]+"...[truncated]", got.ErrorMessage)
}

// A full Job capacity hands nothing over: a due row stays pending, and since
// waiting for capacity is not a failed try, its retry_count is unchanged.
func TestDispatcher_AFullCapacityHandsNothingOver(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	for i := 0; i < 5; i++ {
		seedRunning(t, db)
	}
	id := seedJob(t, db, 3, 0)

	require.NoError(t, newTestDispatcher(db, 5).ProcessBatch(context.Background()))

	assert.Zero(t, runIntentCount(t, db), "nothing is handed over when the cap is reached")
	var status string
	var rc int
	require.NoError(t, db.QueryRow(`SELECT status, retry_count FROM deployments WHERE id=$1`, id).Scan(&status, &rc))
	assert.Equal(t, "pending", status, "throttled row stays pending")
	assert.Equal(t, 0, rc, "throttle is not a retry — retry_count unchanged")
}

func TestDispatcher_HeadroomLimitsBatch(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	for i := 0; i < 3; i++ {
		seedRunning(t, db)
	}
	for i := 0; i < 5; i++ {
		seedJob(t, db, 3, 0)
	}

	require.NoError(t, newTestDispatcher(db, 5).ProcessBatch(context.Background()))

	assert.Equal(t, 2, runIntentCount(t, db), "only headroom (cap minus in-flight rows) is handed over")
	assert.Equal(t, 2, countByStatus(t, db, "starting"))
	assert.Equal(t, 3, countByStatus(t, db, "pending"))
}

// A row whose job_params cannot be read as a dispatch fails for good, reported
// from the identity the row itself holds, before any worker or recipe is
// asked for.
func TestDispatcher_CorruptedJobParamsMarksFailedWithRowIdentity(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)

	taskID := uuid.New()
	runID := uuid.New()
	// Valid JSONB, but a JSON string — cannot unmarshal into DeployTask.
	_, err := db.Exec(
		`INSERT INTO deployments (id, task_id, run_id, job_params, max_retries, retry_count, next_attempt_at, tenant_id)
		 VALUES ($1, $2, $3, '"corrupt"'::jsonb, 3, 0, NOW() - interval '1 minute', 'default')`,
		uuid.New(), taskID, runID)
	require.NoError(t, err)
	notifier := &recordingNotifier{}

	require.NoError(t, workerDispatcher(db, fakeRecipes{}, notifier).ProcessBatch(context.Background()))

	assert.Zero(t, runIntentCount(t, db), "nothing is handed to the worker when the payload is corrupt")
	assert.Empty(t, notifier.workers())
	var reason string
	require.NoError(t, db.Get(&reason, `SELECT facts->>'failure_reason' FROM deployments WHERE task_id = $1`, taskID))
	assert.Equal(t, "malformed_dispatch", reason, "a dispatch that does not decode cannot run")

	var status string
	require.NoError(t, db.QueryRow(`SELECT status FROM deployments WHERE id=$1`,
		// the row id differs from taskID; look it up by task_id
		mustDeploymentID(t, db, taskID)).Scan(&status))
	assert.Equal(t, "failed", status)
	assert.Equal(t, 1, outboxCountByType(t, db, event.EventTypeTaskStatusReport))
	assert.Equal(t, 0, outboxCountByType(t, db, "node_updated"), "a launch failure writes its report only")

	// The report carries the row's task_id and run (identity fallback).
	got := failedReport(t, db)
	assert.Equal(t, taskID.String(), got.TaskID, "the report uses the row's task_id")
	assert.Equal(t, runID.String(), got.RunID)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, got.Status)
	assert.Equal(t, "malformed_dispatch", got.FailureReason)
}

func mustDeploymentID(t *testing.T, db *sqlx.DB, taskID uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	require.NoError(t, db.QueryRow(`SELECT id FROM deployments WHERE task_id=$1`, taskID).Scan(&id))
	return id
}

// countingFailSaveRepo wraps a real repository and fails the Nth Save call,
// to exercise per-row transaction isolation.
type countingFailSaveRepo struct {
	repository.DeploymentRepository
	count  *int
	failAt int
}

func (r *countingFailSaveRepo) Save(ctx context.Context, d *model.Deployment) error {
	*r.count++
	if *r.count == r.failAt {
		return errors.New("save boom")
	}
	return r.DeploymentRepository.Save(ctx, d)
}

// TestDispatcher_PerRowTransaction_FailureDoesNotRollBackOthers verifies that
// each deployment is handed over in its own transaction: when the second
// deployment's Save fails, the first stays handed over (committed with its
// Run intent) rather than rolling back with it, and the second's Run intent
// rolls back with its row.
func TestDispatcher_PerRowTransaction_FailureDoesNotRollBackOthers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)

	older := seedJobAt(t, db, time.Now().Add(-2*time.Minute), 3, 0)
	newer := seedJobAt(t, db, time.Now().Add(-1*time.Minute), 3, 0)

	saveCount := 0
	factory := func(exec outbox.Executor) repository.DeploymentRepository {
		return &countingFailSaveRepo{
			DeploymentRepository: postgres.NewDeploymentsRepository(exec, testLogger()),
			count:                &saveCount,
			failAt:               2, // the second deployment's Save fails
		}
	}
	disp := deployer.NewDispatcher(db, factory, aggRepoFactory, admissionFactory, cancelledFactory, 50, testLogger(),
		deployer.DispatcherConfig{Worker: workerPath(fakeRecipes{}, &recordingNotifier{})})

	require.Error(t, disp.ProcessBatch(context.Background()), "second row's Save error surfaces")

	assert.Equal(t, "starting", countStatusOf(t, db, older), "first deployment committed in its own transaction")
	assert.True(t, hasRunIntent(t, db, older))
	assert.Equal(t, "reserved", countStatusOf(t, db, newer),
		"second deployment's launch rolled back — its reservation stands until the reconciler returns it to pending")
	assert.False(t, hasRunIntent(t, db, newer), "its Run intent rolled back with it")
}

func TestDispatcher_CapCountsInFlightRows(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	for i := 0; i < 3; i++ {
		seedRunning(t, db)
	}
	for i := 0; i < 5; i++ {
		seedJob(t, db, 3, 0)
	}

	require.NoError(t, newTestDispatcher(db, 4).ProcessBatch(context.Background()))

	assert.Equal(t, 1, runIntentCount(t, db), "three running rows leave room for one under a Job capacity of four")
	assert.Equal(t, 1, countByStatus(t, db, "starting"))
	assert.Equal(t, 4, countByStatus(t, db, "pending"))

	require.NoError(t, newTestDispatcher(db, 2).ProcessBatch(context.Background()))
	assert.Equal(t, 1, runIntentCount(t, db), "a cap lowered below what is in flight admits nothing")
}

// pausingAdmission holds a claim between its count and its reservation until
// resume closes (or a second passes), so a test can run a second claimer in
// that window.
type pausingAdmission struct {
	repository.AdmissionRepository
	counted chan<- struct{}
	resume  <-chan struct{}
}

func (p pausingAdmission) HeldByTenant(ctx context.Context) (map[string]int, error) {
	n, err := p.AdmissionRepository.HeldByTenant(ctx)
	p.counted <- struct{}{}
	select {
	case <-p.resume:
	case <-time.After(time.Second):
	}
	return n, err
}

func TestDispatcher_ConcurrentClaimsNeverExceedTheCap(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	for i := 0; i < 10; i++ {
		seedJob(t, db, 3, 0)
	}
	counted := make(chan struct{}, 1)
	resume := make(chan struct{})
	pausing := func(exec outbox.Executor) repository.AdmissionRepository {
		return pausingAdmission{postgres.NewAdmissionRepository(exec, testLogger()), counted, resume}
	}
	first := newTestDispatcherWith(db, 3, deployer.DispatcherConfig{}, pausing)
	second := newTestDispatcherWith(db, 3, deployer.DispatcherConfig{}, admissionFactory)

	firstDone := make(chan error, 1)
	go func() { firstDone <- first.ProcessBatch(context.Background()) }()
	<-counted // the first claimer has counted 0 in flight and holds the scope
	secondDone := make(chan error, 1)
	go func() {
		err := second.ProcessBatch(context.Background())
		close(resume)
		secondDone <- err
	}()
	require.NoError(t, <-firstDone)
	require.NoError(t, <-secondDone)

	// Without the scope lock the second claimer counts 0 too, reserves three
	// rows while the first waits, and the first then reserves three more.
	assert.Equal(t, 3, countByStatus(t, db, "starting"))
	assert.Equal(t, 7, countByStatus(t, db, "pending"))
	assert.Equal(t, 3, runIntentCount(t, db))
}

// A try that finds no worker of the tenant gives its Job capacity back at
// once: the row returns to pending, not due again in the same pass, and no
// row stays reserved.
func TestDispatcher_TransientFailureFreesItsCapacity(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	id := seedJob(t, db, 3, 0)

	require.NoError(t, newTestDispatcher(db, 1).ProcessBatch(context.Background()))

	var status string
	var retry int
	require.NoError(t, db.QueryRow(`SELECT status, retry_count FROM deployments WHERE id = $1`, id).Scan(&status, &retry))
	assert.Equal(t, "pending", status)
	assert.Equal(t, 1, retry, "the row is tried once, not reserved again in the same pass")
	assert.Equal(t, 0, countByStatus(t, db, "reserved"))
}

// TestDispatcher_ReadmitsAReturnedReservation: a reservation whose dispatcher
// died goes back to pending, and the next claim admits it like any queued row.
// The dead launcher wrote no Run intent of it, since the intent commits only
// with the row's move to starting, so the attempt is handed over once.
func TestDispatcher_ReadmitsAReturnedReservation(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	id := seedJob(t, db, 3, 0)
	_, err := db.Exec(`UPDATE deployments SET status = 'reserved', state_changed_at = NOW() - interval '5 minutes' WHERE id = $1`, id)
	require.NoError(t, err)
	returned, err := postgres.NewAdmissionRepository(db, testLogger()).ReturnStaleReserved(context.Background(), 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{id}, returned)

	require.NoError(t, newTestDispatcher(db, 5).ProcessBatch(context.Background()))

	assert.Equal(t, "starting", countStatusOf(t, db, id))
	assert.Equal(t, 1, runIntentCount(t, db))
}

type chanWaker chan struct{}

func (c chanWaker) Wake() <-chan struct{} { return c }

func TestDispatcher_WakesWithoutWaitingForTheTick(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	w := make(chanWaker, 1)
	d := newTestDispatcherWith(db, 5, deployer.DispatcherConfig{Tick: time.Hour, Waker: w}, admissionFactory)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	defer func() { cancel(); <-done }()

	time.Sleep(300 * time.Millisecond) // the start-up pass finds nothing
	id := seedJob(t, db, 3, 0)
	time.Sleep(300 * time.Millisecond)
	require.Equal(t, "pending", countStatusOf(t, db, id), "no tick within an hour, so nothing runs until woken")

	w <- struct{}{}
	require.Eventually(t, func() bool { return countStatusOf(t, db, id) == "starting" }, 5*time.Second, 50*time.Millisecond)
}

// An attempt that cannot be handed to the worker records why: no worker of
// its tenant was registered on any try, or the recipe builder refuses the
// dispatch for good, which fails it at once, with no Run intent and nothing
// told to any instance.
func TestDispatcher_RecordsWhyTheAttemptCouldNotBeHandedToTheWorker(t *testing.T) {
	// The refusal the command resolver gives an unknown-external node, wrapped as the
	// recipe builder wraps a pod spec it cannot build.
	_, noCommand := commandcfg.Defaults().NodeCommand("svc", pkgmodel.OperationRun, pkgmodel.NodeTypeUnknownExternal, "orders")
	require.Error(t, noCommand)
	noCommand = fmt.Errorf("failed to build pod spec: %w", noCommand)

	for name, c := range map[string]struct {
		recipes    fakeRecipes
		noWorker   bool
		retryCount int
		wantReason string
		wantClass  string
	}{
		"no worker on every try":   {noWorker: true, retryCount: 2, wantReason: "create_failed", wantClass: "infra"},
		"an undeclared type":       {recipes: fakeRecipes{err: errors.Join(deploy.ErrInvalidNodeType, pkgevents.ErrPermanent)}, wantReason: "invalid_node_type", wantClass: "invalid"},
		"an unknown-external node": {recipes: fakeRecipes{err: noCommand}, wantReason: "invalid_node_type", wantClass: "invalid"},
		"no timeout":               {recipes: fakeRecipes{err: errors.Join(deploy.ErrMalformedDispatch, pkgevents.ErrPermanent)}, wantReason: "malformed_dispatch", wantClass: "invalid"},
		"another field":            {recipes: fakeRecipes{err: errors.Join(errors.New("image_tag missing"), pkgevents.ErrPermanent)}, wantReason: "malformed_dispatch", wantClass: "invalid"},
		"an unsupported operation": {recipes: fakeRecipes{err: fmt.Errorf("%w: operation \"test\" is not supported for python node", pkgevents.ErrPermanent)},
			wantReason: "malformed_dispatch", wantClass: "invalid"},
		"a file kept nowhere": {recipes: fakeRecipes{unplaced: true}, wantReason: "malformed_dispatch", wantClass: "invalid"},
	} {
		t.Run(name, func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			if !c.noWorker {
				registerWorker(t, db)
			}
			id := seedJob(t, db, 3, c.retryCount)
			notifier := &recordingNotifier{}

			require.NoError(t, workerDispatcher(db, c.recipes, notifier).ProcessBatch(context.Background()))

			var reason string
			require.NoError(t, db.Get(&reason, `SELECT facts->>'failure_reason' FROM deployments WHERE id = $1`, id))
			assert.Equal(t, c.wantReason, reason)
			assert.Equal(t, "failed", countStatusOf(t, db, id))
			got := failedReport(t, db)
			assert.Equal(t, pkgmodel.AttemptStatusFailed, got.Status)
			assert.Equal(t, c.wantReason, got.FailureReason)
			assert.Equal(t, c.wantClass, got.FailureClass)
			assert.Zero(t, runIntentCount(t, db))
			assert.Empty(t, notifier.workers())
		})
	}
}

// fencingAdmission fences run, on another connection, once the claim has
// reserved its rows and before the claim commits: the launch then finds a
// reserved row of a fenced run whose fence never ended it.
type fencingAdmission struct {
	repository.AdmissionRepository
	db  *sqlx.DB
	run uuid.UUID
}

func (f fencingAdmission) ReserveNext(ctx context.Context, limit int, rooms model.ClaimRooms) ([]uuid.UUID, error) {
	ids, err := f.AdmissionRepository.ReserveNext(ctx, limit, rooms)
	if err != nil {
		return nil, err
	}
	if _, err := f.db.ExecContext(ctx, `INSERT INTO cancelled_runs (run_id) VALUES ($1)`, f.run); err != nil {
		return nil, err
	}
	return ids, nil
}

// countedStops is a ports.StopMetrics that counts the attempts reported
// stopped. It is safe for concurrent use.
type countedStops struct {
	mu      sync.Mutex
	stopped int
}

func (c *countedStops) AttemptStopped() { c.mu.Lock(); c.stopped++; c.mu.Unlock() }

func (c *countedStops) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stopped
}

// The launch reads the fence under the row lock: a reserved row of a run
// fenced after it was claimed is handed to no worker, though its tenant has
// one: it ends done with the outcome stopped, is reported stopped and is
// counted once its launch commits, so it never stays reserved. No Run of it
// is written, so no Job of it exists.
func TestLaunch_AFencedReservedRowEndsStoppedAndWritesNoRun(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	registerWorker(t, db)
	runID := uuid.New()
	cmd := command.DeployTask{TenantID: "default", TaskID: uuid.NewString(), RunID: runID.String(), ScheduleName: "daily",
		ProjectName: "dbt", SchemaName: "public", TableName: "orders", JobName: "dbt-public-orders-" + runID.String()[:8],
		NodeType: "dbt-model", ImageTag: "sha-abc", Operation: "run", TimeoutSeconds: 3600}
	added, err := repoFactory(db).AddAttempt(ctx, model.NewDeployment(cmd, nil, time.Now().Add(-time.Minute)))
	require.NoError(t, err)
	require.True(t, added)
	fencing := func(exec outbox.Executor) repository.AdmissionRepository {
		return fencingAdmission{AdmissionRepository: admissionFactory(exec), db: db, run: runID}
	}
	stops, notifier := &countedStops{}, &recordingNotifier{}

	require.NoError(t, newTestDispatcherWith(db, 50, deployer.DispatcherConfig{StopMetrics: stops,
		Worker: workerPath(fakeRecipes{}, notifier)}, fencing).ProcessBatch(ctx))

	got, found, err := repoFactory(db).LoadByTaskAttempt(ctx, cmd.TaskID, 0)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, model.OutcomeStopped, got.Outcome())
	assert.NotNil(t, got.Facts().StopRequestedAt)
	assert.Nil(t, got.DeployedAt())
	assert.False(t, got.RunsOnWorker(), "handed to no worker")
	assert.Zero(t, runIntentCount(t, db), "no Run is written for a fenced run")
	assert.Empty(t, notifier.workers())
	assert.Equal(t, 1, stops.count(), "the stopped attempt is counted once its launch commits")
	require.Equal(t, 1, outboxCountByType(t, db, event.EventTypeTaskStatusReport))
	report := failedReport(t, db)
	assert.Equal(t, pkgmodel.AttemptStatusStopped, report.Status)
	assert.Empty(t, report.FailureReason)
	assert.Equal(t, cmd.JobName, report.JobName)
}
