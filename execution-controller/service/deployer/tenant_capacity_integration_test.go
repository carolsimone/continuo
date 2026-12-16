//go:build integration

package deployer_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/serialization"
	"github.com/carolsimone/continuo/execution-controller/service/deployer"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deployablePayload is the job_params of a deployable dbt model attempt,
// whose task_id and run_id each insert replaces per row.
func deployablePayload(t testing.TB) []byte {
	t.Helper()
	payload, err := json.Marshal(serialization.DeployTaskFromDomain(command.DeployTask{
		ScheduleName: "daily", ProjectName: "dbt", SchemaName: "public", TableName: "orders",
		JobName: "dbt-public-orders", NodeType: "dbt-model", ImageTag: "sha-abc", Attempt: 0,
	}))
	require.NoError(t, err)
	return payload
}

// seedAttemptsOf inserts count deployable attempts of tenant in status, each
// of a run of its own, due at due.
func seedAttemptsOf(t *testing.T, db *sqlx.DB, tenant string, count int, status string, due time.Time) {
	t.Helper()
	_, err := db.Exec(`
		INSERT INTO deployments (task_id, run_id, job_params, status, next_attempt_at, tenant_id)
		SELECT task, run, jsonb_set(jsonb_set($1::jsonb, '{task_id}', to_jsonb(task::text)), '{run_id}', to_jsonb(run::text)),
		       $3, $4, $5
		FROM (SELECT gen_random_uuid() AS task, gen_random_uuid() AS run FROM generate_series(1, $2::int)) g`,
		deployablePayload(t), count, status, due, tenant)
	require.NoError(t, err)
}

// registerWorkerOffering leaves tenant's worker connected, its Hello
// offering capacity Jobs.
func registerWorkerOffering(t *testing.T, db *sqlx.DB, tenant string, capacity uint32) {
	t.Helper()
	_, _, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(), workerconn.Taking{
		Identity: workerconn.Identity{TenantID: tenant, WorkerID: "worker"}, Instance: "ec-1", JobCapacity: capacity}, time.Minute)
	require.NoError(t, err)
}

// startedOf counts tenant's attempts handed to its worker and not ended.
func startedOf(t *testing.T, db *sqlx.DB, tenant string) int {
	t.Helper()
	var n int
	require.NoError(t, db.Get(&n, `SELECT count(*) FROM deployments WHERE tenant_id = $1 AND status = 'starting'`, tenant))
	return n
}

// endOneRunning ends one of tenant's running attempts, freeing its Job
// capacity.
func endOneRunning(t *testing.T, db *sqlx.DB, tenant string) {
	t.Helper()
	res, err := db.Exec(`UPDATE deployments SET status = 'done', outcome = 'ok'
		WHERE id = (SELECT id FROM deployments WHERE tenant_id = $1 AND status = 'running' LIMIT 1)`, tenant)
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), n, "%s has a running attempt to end", tenant)
}

func tenantDispatcher(db *sqlx.DB, ceiling int, shares map[string]int) *deployer.Dispatcher {
	return newTestDispatcherWith(db, ceiling, deployer.DispatcherConfig{TenantJobShares: shares}, admissionFactory)
}

// acme queues 500 attempts and globex 5 after it: one claim pass under a Job
// capacity of 50 hands all of globex's to its worker beside 45 of acme's.
func TestDispatcher_AQuietTenantsAttemptsStartAtOnceBesideABusyOnes(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOf(t, db, "acme")
	registerWorkerOf(t, db, "globex")
	seedAttemptsOf(t, db, "acme", 500, "pending", time.Now().Add(-10*time.Minute))
	seedAttemptsOf(t, db, "globex", 5, "pending", time.Now().Add(-time.Minute))

	require.NoError(t, tenantDispatcher(db, 50, nil).ProcessBatch(context.Background()))

	assert.Equal(t, 5, startedOf(t, db, "globex"))
	assert.Equal(t, 45, startedOf(t, db, "acme"))
	assert.Equal(t, 50, runIntentCount(t, db), "the install's Job capacity holds")
}

// acme holds the whole Job capacity when globex queues 5: as acme's Jobs end
// one at a time, each freed place goes to globex, which holds fewer, until
// its 5 run; only then does acme get one back.
func TestDispatcher_AFreedPlaceGoesToTheTenantHoldingFewer(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOf(t, db, "acme")
	registerWorkerOf(t, db, "globex")
	seedAttemptsOf(t, db, "acme", 50, "running", time.Now().Add(-time.Hour))
	seedAttemptsOf(t, db, "acme", 20, "pending", time.Now().Add(-30*time.Minute))
	seedAttemptsOf(t, db, "globex", 5, "pending", time.Now().Add(-time.Minute))
	disp := tenantDispatcher(db, 50, nil)

	require.NoError(t, disp.ProcessBatch(context.Background()))
	assert.Zero(t, runIntentCount(t, db), "no place is free")
	for i := 1; i <= 5; i++ {
		endOneRunning(t, db, "acme")
		require.NoError(t, disp.ProcessBatch(context.Background()))
		assert.Equal(t, i, startedOf(t, db, "globex"), "freed place %d goes to globex", i)
		assert.Zero(t, startedOf(t, db, "acme"))
	}
	endOneRunning(t, db, "acme")
	require.NoError(t, disp.ProcessBatch(context.Background()))
	assert.Equal(t, 1, startedOf(t, db, "acme"), "with globex's queue empty, acme gets the next place")
}

// A tenant never holds more Jobs than its Job share, and its share holds no
// other tenant back.
func TestDispatcher_ATenantNeverHoldsMoreThanItsShare(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOf(t, db, "acme")
	registerWorkerOf(t, db, "globex")
	seedAttemptsOf(t, db, "acme", 1, "running", time.Now().Add(-time.Hour))
	seedAttemptsOf(t, db, "acme", 10, "pending", time.Now().Add(-10*time.Minute))
	seedAttemptsOf(t, db, "globex", 8, "pending", time.Now().Add(-time.Minute))
	disp := tenantDispatcher(db, 50, map[string]int{"acme": 3})

	require.NoError(t, disp.ProcessBatch(context.Background()))
	require.NoError(t, disp.ProcessBatch(context.Background()))

	assert.Equal(t, 2, startedOf(t, db, "acme"), "acme's share of 3 holds its running attempt and two more")
	assert.Equal(t, 8, startedOf(t, db, "globex"))
}

// A tenant never holds more Jobs than its worker offered in Hello.
func TestDispatcher_ATenantNeverHoldsMoreThanItsWorkerOffers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOffering(t, db, "acme", 2)
	seedAttemptsOf(t, db, "acme", 10, "pending", time.Now().Add(-time.Minute))
	disp := tenantDispatcher(db, 50, map[string]int{"acme": 20})

	require.NoError(t, disp.ProcessBatch(context.Background()))
	require.NoError(t, disp.ProcessBatch(context.Background()))

	assert.Equal(t, 2, startedOf(t, db, "acme"))
}

// The install's Job capacity bounds every tenant together, and the tenants
// take it in turn.
func TestDispatcher_TheInstallsJobCapacityBoundsEveryTenant(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOf(t, db, "acme")
	registerWorkerOf(t, db, "globex")
	seedAttemptsOf(t, db, "acme", 40, "pending", time.Now().Add(-10*time.Minute))
	seedAttemptsOf(t, db, "globex", 40, "pending", time.Now().Add(-time.Minute))
	disp := tenantDispatcher(db, 30, map[string]int{"acme": 40, "globex": 40})

	require.NoError(t, disp.ProcessBatch(context.Background()))
	require.NoError(t, disp.ProcessBatch(context.Background()))

	assert.Equal(t, 15, startedOf(t, db, "acme"))
	assert.Equal(t, 15, startedOf(t, db, "globex"))
}

// A schema Job's first try is a Run like any other: it is written waiting for
// a claim, with no Run intent, waits while its tenant holds its whole Job
// capacity, and the claim hands it to the worker once a place is free.
func TestDispatcher_ASchemaJobsFirstTryWaitsForItsTenantsJobCapacity(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	registerWorkerOf(t, db, "acme")
	seedAttemptsOf(t, db, "acme", 2, "running", time.Now().Add(-time.Hour))
	jobs := workerjobs.New(workerjobs.Deps{Recipes: namedJobRecipes{}, Logger: testLogger()})
	path := workerPath(fakeRecipes{}, &recordingNotifier{})
	path.Jobs = jobs
	disp := newTestDispatcherWith(db, 50, deployer.DispatcherConfig{Worker: path, TenantJobShares: map[string]int{"acme": 2}}, admissionFactory)
	u := postgres.NewPostgresUnitOfWork(db, testLogger())
	require.NoError(t, u.Begin(context.Background()))
	require.NoError(t, jobs.CreateSchema(context.Background(), u, "acme", "sales", "rel-1", "_candidate_rel_1", model.ModeValidation))
	require.NoError(t, u.Commit())
	schemaJobsDueNow(t, db)
	schemaJob := func() string {
		var status string
		require.NoError(t, db.Get(&status, `SELECT status FROM deployments WHERE mode = 'schema_create' AND release_id = 'rel-1'`))
		return status
	}

	assert.Equal(t, "pending", schemaJob(), "the first try waits for a claim")
	require.NoError(t, disp.ProcessBatch(context.Background()))
	assert.Equal(t, "pending", schemaJob(), "acme holds its whole share")
	assert.Zero(t, runIntentCount(t, db))

	endOneRunning(t, db, "acme")
	require.NoError(t, disp.ProcessBatch(context.Background()))
	assert.Equal(t, "starting", schemaJob())
	assert.Equal(t, 1, runIntentCount(t, db))
}

// schemaJobsDueNow makes every pending schema Job try due by the database's
// clock, which the claim compares with: a try is written due at
// execution-controller's clock, which may run a few milliseconds ahead of the
// test database's, and these tests claim it at once.
func schemaJobsDueNow(t *testing.T, db *sqlx.DB) {
	t.Helper()
	_, err := db.Exec(`UPDATE deployments SET next_attempt_at = NOW() - interval '1 second'
		WHERE mode IN ('schema_create', 'schema_drop') AND status = 'pending'`)
	require.NoError(t, err)
}
