//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeRecipes writes a one-container recipe named after the Job, whose parse
// cache is kept in object storage, or fails with err. With unplaced, the
// recipe names its parse cache yet says nowhere where the file is kept.
type fakeRecipes struct {
	err      error
	unplaced bool
}

func (f fakeRecipes) TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error) {
	if f.err != nil {
		return workerconn.RunPlan{}, f.err
	}
	plan := workerconn.RunPlan{Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: spec.JobName, Kind: recipe.KindTask,
		StartTimeoutSeconds: 900, DeadlineSeconds: 4500}, Scratch: []string{"parse-cache"},
		Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/dbt@sha256:aa", Profile: recipe.ProfileBase}},
		Inputs:     []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true}}},
		Files: map[string]workerconn.FilePlace{"parse-cache": {Location: "s3://continuo-artifacts/tenants/default/projects/sales/parse-cache/v1/partial_parse.msgpack"}}}
	if f.unplaced {
		plan.Files = nil
	}
	return plan, nil
}

func (f fakeRecipes) LegRecipe(model.Mode, deploy.ValidationJobSpec) (workerconn.RunPlan, error) {
	panic("a task's attempt never asks for a leg's recipe")
}

// recordingNotifier records which workers were told of a new intent, and
// answers each notification with err.
type recordingNotifier struct {
	mu       sync.Mutex
	notified []workerconn.Identity
	err      error
}

func (n *recordingNotifier) Notify(_ context.Context, id workerconn.Identity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notified = append(n.notified, id)
	return n.err
}

func (n *recordingNotifier) workers() []workerconn.Identity {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]workerconn.Identity(nil), n.notified...)
}

func intentFactory(exec outbox.Executor) repository.WorkerIntentRepository {
	return postgres.NewWorkerIntentRepository(exec)
}

// workerPath is the hand-over to the worker with recipes from recipes,
// telling notifier of each new intent, with a start timeout of 15 minutes.
func workerPath(recipes fakeRecipes, notifier *recordingNotifier) *deployer.WorkerPath {
	return &deployer.WorkerPath{Recipes: recipes, NewIntents: intentFactory, Notifier: notifier, StartTimeout: 15 * time.Minute}
}

func workerDispatcher(db *sqlx.DB, recipes fakeRecipes, notifier *recordingNotifier) *deployer.Dispatcher {
	return newTestDispatcherWith(db, 50, deployer.DispatcherConfig{Worker: workerPath(recipes, notifier)}, admissionFactory)
}

// registerWorker leaves tenant default's worker registered with no
// connection: it connected once and its connection closed.
func registerWorker(t *testing.T, db *sqlx.DB) workerconn.Identity {
	t.Helper()
	return registerWorkerOf(t, db, "default")
}

// registerWorkerOf leaves tenant's worker registered with no connection.
func registerWorkerOf(t testing.TB, db *sqlx.DB, tenant string) workerconn.Identity {
	t.Helper()
	id := workerconn.Identity{TenantID: tenant, WorkerID: "worker"}
	repo := postgres.NewWorkerConnectionRepository(db)
	lease, _, err := repo.Take(context.Background(), workerconn.Taking{Identity: id, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
	require.NoError(t, repo.Release(context.Background(), "ec-1", lease, workerconn.DisconnectWorkerClosed))
	return id
}

// seedOperation inserts a pending dbt model attempt of operation op.
func seedOperation(t *testing.T, db *sqlx.DB, op string) uuid.UUID {
	t.Helper()
	return seedTask(t, db, "dbt-model", op)
}

// seedTask stores a reserved-to-be attempt of a node of nodeType whose
// operation is op.
func seedTask(t *testing.T, db *sqlx.DB, nodeType, op string) uuid.UUID {
	t.Helper()
	id := uuid.New()
	payload, err := json.Marshal(serialization.DeployTaskFromDomain(command.DeployTask{
		TaskID: uuid.New().String(), RunID: uuid.New().String(), ScheduleName: "daily", ProjectName: "dbt",
		SchemaName: "public", TableName: "orders", JobName: "dbt-public-orders-" + uuid.NewString()[:8],
		NodeType: nodeType, ImageTag: "sha-abc", Operation: op, TimeoutSeconds: 3600,
	}))
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id)
		VALUES ($1, $2, $3, $4, NOW() - interval '1 minute', 'default')`, id, uuid.New(), uuid.New(), payload)
	require.NoError(t, err)
	return id
}

type handedRow struct {
	Status     string     `db:"status"`
	WorkerID   *string    `db:"worker_id"`
	StartBy    *time.Time `db:"start_by"`
	DeployedAt *time.Time `db:"deployed_at"`
}

// A dbt run is handed to the tenant's worker in the launch's transaction: it
// writes the Run intent, with its recipe and start-by time and no number,
// and marks the row starting. Nothing waits for the worker, which has no
// connection: the transaction commits, and the worker is notified after it.
func TestLaunch_HandsADbtRunToTheWorkerWhileTheWorkerIsOffline(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	worker := registerWorker(t, db)
	id := seedOperation(t, db, "")
	notifier := &recordingNotifier{}
	before := time.Now()

	require.NoError(t, workerDispatcher(db, fakeRecipes{}, notifier).ProcessBatch(context.Background()))

	var row handedRow
	require.NoError(t, db.Get(&row, `SELECT status, worker_id, start_by, deployed_at FROM deployments WHERE id = $1`, id))
	assert.Equal(t, "starting", row.Status)
	require.NotNil(t, row.WorkerID)
	assert.Equal(t, "worker", *row.WorkerID)
	require.NotNil(t, row.StartBy)
	assert.WithinDuration(t, before.Add(15*time.Minute), *row.StartBy, 5*time.Second)
	assert.Nil(t, row.DeployedAt, "no Job until the worker accepts the Run")

	var intent struct {
		Number *int64 `db:"number"`
		Kind   string `db:"kind"`
		Recipe []byte `db:"recipe"`
		Files  []byte `db:"files"`
	}
	require.NoError(t, db.Get(&intent, `SELECT number, kind, recipe, files FROM worker_intents WHERE deployment_id = $1`, id))
	assert.Nil(t, intent.Number, "numbered only when sent")
	assert.Equal(t, "run", intent.Kind)
	r, err := recipe.Decode(intent.Recipe)
	require.NoError(t, err)
	assert.Equal(t, "dbt-job", r.Main().Name)
	assert.Equal(t, "parse-cache", r.Inputs[0].ID, "the recipe names the parse cache by its id")
	assert.NotContains(t, string(intent.Recipe), "s3://", "the recipe never says where a file is stored")
	assert.JSONEq(t, `{"parse-cache": {"location": "s3://continuo-artifacts/tenants/default/projects/sales/parse-cache/v1/partial_parse.msgpack"}}`,
		string(intent.Files), "the Run intent keeps where execution-controller keeps it")
	place, found, err := postgres.NewWorkerIntentRepository(db).RunFile(context.Background(), worker, id, "parse-cache")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, workerconn.FilePlace{Location: "s3://continuo-artifacts/tenants/default/projects/sales/parse-cache/v1/partial_parse.msgpack"}, place)
	_, found, err = postgres.NewWorkerIntentRepository(db).RunFile(context.Background(), workerconn.Identity{TenantID: worker.TenantID, WorkerID: "other"}, id, "parse-cache")
	require.NoError(t, err)
	assert.False(t, found, "another worker reads no place of this worker's Run")
	assert.Equal(t, []workerconn.Identity{worker}, notifier.workers())
	assert.Zero(t, outboxCountByType(t, db, event.EventTypeTaskStatusReport), "nothing is reported until the worker answers")
}

// Every dbt operation and every Python kind's run and build is handed to the
// tenant's worker, one Run intent each.
func TestLaunch_HandsEveryDbtOperationAndEveryPythonKindToTheWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	var handed []uuid.UUID
	for _, op := range []string{"test", "build", "full_refresh"} {
		handed = append(handed, seedOperation(t, db, op))
	}
	for _, nodeType := range []string{"python-node", "python-csv", "python-api"} {
		handed = append(handed, seedTask(t, db, nodeType, ""), seedTask(t, db, nodeType, "build"))
	}

	require.NoError(t, workerDispatcher(db, fakeRecipes{}, &recordingNotifier{}).ProcessBatch(context.Background()))

	for _, id := range handed {
		var row handedRow
		require.NoError(t, db.Get(&row, `SELECT status, worker_id, start_by, deployed_at FROM deployments WHERE id = $1`, id))
		assert.Equal(t, "starting", row.Status)
		require.NotNil(t, row.WorkerID)
		assert.Equal(t, "worker", *row.WorkerID)
	}
	assert.Equal(t, len(handed), runIntentCount(t, db), "one Run intent each")
}

// A tenant without a worker cannot run an attempt: each launch that finds no
// worker returns the row to pending, waiting longer after every try, writes
// no Run intent and reports nothing; once its tries are spent the attempt
// fails create_failed, which run-controller may retry.
func TestLaunch_ATenantWithoutAWorkerIsTriedWithAGrowingWaitThenFails(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	id := seedJob(t, db, 3, 0)
	notifier := &recordingNotifier{}
	d := newTestDispatcherWith(db, 50, deployer.DispatcherConfig{BackoffBase: time.Minute, BackoffCap: 10 * time.Minute,
		Worker: workerPath(fakeRecipes{}, notifier)}, admissionFactory)

	for try, wait := range []time.Duration{time.Minute, 2 * time.Minute} {
		before := time.Now()
		require.NoError(t, d.ProcessBatch(ctx))
		var row struct {
			Status        string    `db:"status"`
			RetryCount    int       `db:"retry_count"`
			NextAttemptAt time.Time `db:"next_attempt_at"`
		}
		require.NoError(t, db.Get(&row, `SELECT status, retry_count, next_attempt_at FROM deployments WHERE id = $1`, id))
		assert.Equal(t, "pending", row.Status, "try %d", try+1)
		assert.Equal(t, try+1, row.RetryCount)
		assert.WithinDuration(t, before.Add(wait), row.NextAttemptAt, 5*time.Second, "the wait grows with every try")
		assert.Zero(t, outboxCountByType(t, db, event.EventTypeTaskStatusReport), "no report while tries remain")
		dueNow(t, db, id)
	}
	require.NoError(t, d.ProcessBatch(ctx))

	assert.Equal(t, "failed", countStatusOf(t, db, id))
	report := failedReport(t, db)
	assert.Equal(t, pkgmodel.AttemptStatusFailed, report.Status)
	assert.Equal(t, "infra", report.FailureClass, "run-controller may retry the task")
	assert.Equal(t, string(pkgmodel.FailureReasonCreateFailed), report.FailureReason)
	assert.Contains(t, report.ErrorMessage, "no worker of tenant default is registered")
	assert.Zero(t, runIntentCount(t, db))
	assert.Empty(t, notifier.workers())
}

// A notification that fails leaves the hand-over committed: the Run intent
// stands, and the instance that holds the worker's lease sends it at its
// next heartbeat interval.
func TestLaunch_AFailedNotificationLeavesTheHandOverCommitted(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorker(t, db)
	id := seedOperation(t, db, "")
	notifier := &recordingNotifier{err: errors.New("the database closed the connection")}

	require.NoError(t, workerDispatcher(db, fakeRecipes{}, notifier).ProcessBatch(context.Background()))

	assert.Equal(t, "starting", countStatusOf(t, db, id))
	assert.Equal(t, 1, runIntentCount(t, db))
	assert.Len(t, notifier.workers(), 1, "the notification was tried")
}

// namedJobRecipes writes a one-container recipe named after a schema Job's
// or a dependents drop's Job.
type namedJobRecipes struct{}

func (namedJobRecipes) WorkerJobRecipe(_ model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: job.JobName, StartTimeoutSeconds: 60, DeadlineSeconds: 360},
		Containers: []recipe.Container{{Name: "schema-op", Image: "runtime@sha256:aa", Profile: recipe.ProfileNonroot}}}, nil
}

// A schema Job's try that waited for its turn (a create or a drop tried
// again) is handed to the tenant's worker once the dispatcher claims it: its
// Run intent is written and every instance is told.
func TestDispatcher_HandsAWaitingSchemaJobTryToTheTenantsWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	worker := registerWorker(t, db)
	notifier := &recordingNotifier{}
	path := workerPath(fakeRecipes{}, notifier)
	path.Jobs = workerjobs.New(workerjobs.Deps{Recipes: namedJobRecipes{}, Logger: testLogger()})
	d := newTestDispatcherWith(db, 50, deployer.DispatcherConfig{Worker: path}, admissionFactory)
	try, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "default", ReleaseID: "rel-1",
		CandidateSchema: "_candidate_rel_1", Gates: string(model.ModeValidation), Try: 2}, time.Now().Add(-time.Second))
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Add(context.Background(), try))

	require.NoError(t, d.ProcessBatch(context.Background()))

	var row handedRow
	require.NoError(t, db.Get(&row, `SELECT status, worker_id, start_by, deployed_at FROM deployments WHERE id = $1`, try.ID()))
	assert.Equal(t, "starting", row.Status)
	require.NotNil(t, row.WorkerID)
	assert.Equal(t, "worker", *row.WorkerID)
	var runs int
	require.NoError(t, db.Get(&runs, `SELECT count(*) FROM worker_intents WHERE deployment_id = $1 AND kind = 'run'`, try.ID()))
	assert.Equal(t, 1, runs)
	assert.Equal(t, []workerconn.Identity{worker}, notifier.workers())
}

// A schema Job's first try of a tenant with no registered worker fails once
// the dispatcher claims it, and its next try waits its turn, its leg still
// held.
func TestDispatcher_ASchemaJobOfATenantWithNoWorkerIsTriedAgainLater(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	jobs := workerjobs.New(workerjobs.Deps{Recipes: namedJobRecipes{}, Logger: testLogger()})
	path := workerPath(fakeRecipes{}, &recordingNotifier{})
	path.Jobs = jobs
	d := newTestDispatcherWith(db, 50, deployer.DispatcherConfig{Worker: path}, admissionFactory)
	u := postgres.NewPostgresUnitOfWork(db, testLogger())
	require.NoError(t, u.Begin(context.Background()))
	require.NoError(t, jobs.CreateSchema(context.Background(), u, model.ReleaseCheckKey{TenantID: "default", ReleaseID: "rel-1"}, "sales", "_candidate_rel_1", model.ModeValidation))
	require.NoError(t, u.Commit())
	schemaJobsDueNow(t, db)

	require.NoError(t, d.ProcessBatch(context.Background()))

	var tries []struct {
		Status string  `db:"status"`
		Error  *string `db:"error_message"`
	}
	require.NoError(t, db.Select(&tries, `SELECT status, error_message FROM deployments WHERE mode = 'schema_create'
		ORDER BY (job_params->>'try')::int`))
	require.Len(t, tries, 2)
	assert.Equal(t, "failed", tries[0].Status)
	require.NotNil(t, tries[0].Error)
	assert.Equal(t, "no worker of tenant default is registered", *tries[0].Error)
	assert.Equal(t, "pending", tries[1].Status, "the second try waits for its turn")
	assert.Zero(t, runIntentCount(t, db))
}
