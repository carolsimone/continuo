//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeRecipes writes a one-container recipe named after the Job, or fails.
type fakeRecipes struct{ err error }

func (f fakeRecipes) TaskRecipe(spec deploy.JobSpec) (workerconn.RunPlan, error) {
	if f.err != nil {
		return workerconn.RunPlan{}, f.err
	}
	return workerconn.RunPlan{Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: spec.JobName, Kind: recipe.KindTask,
		StartTimeoutSeconds: 900, DeadlineSeconds: 4500}, Scratch: []string{"parse-cache"},
		Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/dbt@sha256:aa", Profile: recipe.ProfileBase}},
		Inputs:     []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true}}},
		Files: map[string]workerconn.FilePlace{"parse-cache": {Location: "s3://continuo-artifacts/sales/parse-cache/v1/partial_parse.msgpack"}}}, nil
}

func (f fakeRecipes) LegRecipe(model.Mode, deploy.ValidationJobSpec) (workerconn.RunPlan, error) {
	panic("a task's attempt never asks for a leg's recipe")
}

// recordingNotifier records which workers were told of a new intent.
type recordingNotifier struct {
	mu       sync.Mutex
	notified []workerconn.Identity
}

func (n *recordingNotifier) Notify(_ context.Context, id workerconn.Identity) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notified = append(n.notified, id)
	return nil
}

func intentFactory(exec outbox.Executor) repository.WorkerIntentRepository {
	return postgres.NewWorkerIntentRepository(exec)
}

func workerDispatcher(db *sqlx.DB, fk *fakeDeployer, recipes fakeRecipes, notifier *recordingNotifier) *deployer.Dispatcher {
	return newTestDispatcherWith(db, fk, 50, deployer.DispatcherConfig{Worker: &deployer.WorkerPath{
		Recipes: recipes, NewIntents: intentFactory, Notifier: notifier, StartTimeout: 15 * time.Minute,
	}}, admissionFactory)
}

// registerWorker leaves tenant default's worker registered with no
// connection: it connected once and its connection closed.
func registerWorker(t *testing.T, db *sqlx.DB) workerconn.Identity {
	t.Helper()
	return registerWorkerOf(t, db, "default")
}

// registerWorkerOf leaves tenant's worker registered with no connection.
func registerWorkerOf(t *testing.T, db *sqlx.DB, tenant string) workerconn.Identity {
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
	fk, notifier := &fakeDeployer{}, &recordingNotifier{}
	before := time.Now()

	require.NoError(t, workerDispatcher(db, fk, fakeRecipes{}, notifier).ProcessBatch(context.Background()))

	assert.Zero(t, fk.calls(), "no Job is created by execution-controller")
	var row handedRow
	require.NoError(t, db.Get(&row, `SELECT status, worker_id, start_by, deployed_at FROM deployments WHERE id = $1`, id))
	assert.Equal(t, "starting", row.Status)
	require.NotNil(t, row.WorkerID)
	assert.Equal(t, "worker", *row.WorkerID)
	require.NotNil(t, row.StartBy)
	assert.WithinDuration(t, before.Add(15*time.Minute), *row.StartBy, 5*time.Second)
	assert.Nil(t, row.DeployedAt, "no Job yet")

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
	assert.JSONEq(t, `{"parse-cache": {"location": "s3://continuo-artifacts/sales/parse-cache/v1/partial_parse.msgpack"}}`,
		string(intent.Files), "the Run intent keeps where execution-controller keeps it")
	place, found, err := postgres.NewWorkerIntentRepository(db).RunFile(context.Background(), worker, id, "parse-cache")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, workerconn.FilePlace{Location: "s3://continuo-artifacts/sales/parse-cache/v1/partial_parse.msgpack"}, place)
	_, found, err = postgres.NewWorkerIntentRepository(db).RunFile(context.Background(), workerconn.Identity{TenantID: worker.TenantID, WorkerID: "other"}, id, "parse-cache")
	require.NoError(t, err)
	assert.False(t, found, "another worker reads no place of this worker's Run")
	assert.Equal(t, []workerconn.Identity{worker}, notifier.notified)
	assert.Zero(t, outboxCountByType(t, db, event.EventTypeTaskStatusReport), "nothing is reported until the worker answers")
}

// Every dbt operation and every Python kind's run and build is handed to the
// tenant's worker: execution-controller creates no Job of its own for any of
// them.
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
	fk := &fakeDeployer{}

	require.NoError(t, workerDispatcher(db, fk, fakeRecipes{}, &recordingNotifier{}).ProcessBatch(context.Background()))

	assert.Zero(t, fk.calls(), "execution-controller creates no Job itself")
	for _, id := range handed {
		var row handedRow
		require.NoError(t, db.Get(&row, `SELECT status, worker_id, start_by, deployed_at FROM deployments WHERE id = $1`, id))
		require.NotNil(t, row.WorkerID)
		assert.Equal(t, "worker", *row.WorkerID)
	}
	var runs int
	require.NoError(t, db.Get(&runs, `SELECT count(*) FROM worker_intents`))
	assert.Equal(t, len(handed), runs, "one Run intent each")
}

// A tenant without a worker cannot run a dbt run: the launch is retried with
// a growing wait, and once its tries are spent the attempt fails
// create_failed, which run-controller retries.
func TestLaunch_ATenantWithoutAWorkerFailsTheRunOnceItsTriesAreSpent(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	id := seedOperation(t, db, "")
	_, err := db.Exec(`UPDATE deployments SET retry_count = 2 WHERE id = $1`, id)
	require.NoError(t, err)
	notifier := &recordingNotifier{}

	require.NoError(t, workerDispatcher(db, &fakeDeployer{}, fakeRecipes{}, notifier).ProcessBatch(context.Background()))

	assert.Equal(t, "failed", countStatusOf(t, db, id))
	report := failedReport(t, db)
	assert.Equal(t, string(pkgmodel.FailureReasonCreateFailed), report.FailureReason)
	assert.Contains(t, report.ErrorMessage, "no worker")
	assert.Empty(t, notifier.notified)
}

func TestLaunch_ATenantWithoutAWorkerWaitsWhileTriesRemain(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	id := seedOperation(t, db, "")

	require.NoError(t, workerDispatcher(db, &fakeDeployer{}, fakeRecipes{}, &recordingNotifier{}).ProcessBatch(context.Background()))

	assert.Equal(t, "pending", countStatusOf(t, db, id))
	var count int
	require.NoError(t, db.Get(&count, `SELECT count(*) FROM worker_intents`))
	assert.Zero(t, count)
}

// A dispatch the recipe builder refuses for good fails at once, with no Run
// intent: a dbt task's, and a Python node's for an operation it does not
// support, which the builder refuses as a permanent error.
func TestLaunch_ARecipeRefusedForGoodFailsTheAttempt(t *testing.T) {
	for name, c := range map[string]struct {
		nodeType, op string
		err          error
	}{
		"a dbt run":          {"dbt-model", "", errors.Join(deploy.ErrMalformedDispatch, pkgevents.ErrPermanent)},
		"a Python node test": {"python-node", "test", fmt.Errorf("%w: operation \"test\" is not supported for python node", pkgevents.ErrPermanent)},
	} {
		t.Run(name, func(t *testing.T) {
			db, cleanup := setupPostgres(t)
			defer cleanup()
			registerWorker(t, db)
			id := seedTask(t, db, c.nodeType, c.op)

			require.NoError(t, workerDispatcher(db, &fakeDeployer{}, fakeRecipes{err: c.err}, &recordingNotifier{}).ProcessBatch(context.Background()))

			assert.Equal(t, "failed", countStatusOf(t, db, id))
			assert.Equal(t, string(pkgmodel.FailureReasonMalformedDispatch), failedReport(t, db).FailureReason)
			var runs int
			require.NoError(t, db.Get(&runs, `SELECT count(*) FROM worker_intents`))
			assert.Zero(t, runs)
		})
	}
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
	d := newTestDispatcherWith(db, &fakeDeployer{}, 50, deployer.DispatcherConfig{Worker: &deployer.WorkerPath{
		Recipes: fakeRecipes{}, NewIntents: intentFactory, Notifier: notifier, StartTimeout: 15 * time.Minute,
		Jobs: workerjobs.New(workerjobs.Deps{Recipes: namedJobRecipes{}, Logger: testLogger()}),
	}}, admissionFactory)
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
	assert.Equal(t, []workerconn.Identity{worker}, notifier.notified)
}
