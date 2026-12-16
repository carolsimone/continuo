//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// handOver stores d, then hands it to the worker "worker" until startBy, as a
// schema Job or a dependents drop is handed over in the transaction that decides it.
func handOver(t *testing.T, repo interface {
	Add(context.Context, *model.Deployment) error
	Save(context.Context, *model.Deployment) error
}, d *model.Deployment, startBy time.Time) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", startBy))
	require.NoError(t, repo.Save(ctx, d))
}

// A try of the schema Job that creates a release check's candidate schema
// is stored with the worker that runs it and read back whole, as the worker's
// reports read it.
func TestRepo_ASchemaJobHandedToTheWorkerRoundTrips(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	job := command.WorkerJob{TenantID: "acme", ReleaseID: "rel-" + uuid.NewString()[:8], CandidateSchema: "_candidate_rel_1",
		Gates: "validation", Try: 2, JobName: "ensure-schema-candidate-rel-1-t2"}
	d, err := model.NewWorkerJob(model.ModeSchemaCreate, job, time.Now())
	require.NoError(t, err)
	startBy := time.Now().Add(5 * time.Minute).Truncate(time.Microsecond)
	handOver(t, repo, d, startBy)

	got, err := repo.LoadForWorker(context.Background(), d.ID())
	require.NoError(t, err)
	assert.Equal(t, model.ModeSchemaCreate, got.Mode())
	assert.Equal(t, job, got.WorkerJob())
	assert.Equal(t, "acme", got.TenantID())
	assert.Equal(t, job.JobName, got.JobName())
	assert.Equal(t, model.StatusStarting, got.Status())
	assert.Equal(t, "worker", got.WorkerID())
	require.NotNil(t, got.StartBy())
	assert.True(t, startBy.Equal(*got.StartBy()))
}

// A try of the dependents drop names the attempt it drops for, the seed's
// relation and the objects, and no release.
func TestRepo_ADependentsDropRoundTrips(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	job := command.WorkerJob{TenantID: "acme", DropFor: uuid.NewString(), Schema: "analytics", Table: "fx_rates",
		Objects: []string{"reporting.fx_daily", "reporting.fx_weekly"}, Try: 1, JobName: "drop-dependents-analytics-fx-rates-1"}
	d, err := model.NewWorkerJob(model.ModeDependentsDrop, job, time.Now())
	require.NoError(t, err)
	handOver(t, repo, d, time.Now().Add(time.Minute))

	got, err := repo.LoadForWorker(context.Background(), d.ID())
	require.NoError(t, err)
	assert.Equal(t, model.ModeDependentsDrop, got.Mode())
	assert.Equal(t, job, got.WorkerJob())
	assert.Equal(t, "worker", got.WorkerID())
}

// A task's command is no worker Job: NewWorkerJob refuses every other mode.
func TestNewWorkerJob_RefusesAModeThatIsNoWorkerJob(t *testing.T) {
	_, err := model.NewWorkerJob(model.ModeValidation, command.WorkerJob{TenantID: "acme"}, time.Now())
	require.Error(t, err)
}

// A try is locked as offline only while its worker has no working connection:
// once the worker reconnects, the settle that found it offline finds nothing
// to fail.
func TestRepo_LockOfflineTry_FindsNothingOnceTheWorkerReconnected(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	conns := postgres.NewWorkerConnectionRepository(db)
	id := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	lease, _, err := conns.Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
	require.NoError(t, conns.Release(ctx, "ec-1", lease, workerconn.DisconnectMissedHeartbeats))
	d, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "acme", ReleaseID: "rel-off",
		CandidateSchema: "_candidate_rel_off", Gates: "validation", Try: 1}, time.Now())
	require.NoError(t, err)
	handOver(t, repo, d, time.Now().Add(-time.Hour))

	_, _, found, err := repo.LockOfflineTry(ctx, d.ID())
	require.NoError(t, err)
	assert.True(t, found, "its worker is offline")

	_, _, err = conns.Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-2"}, 45*time.Second)
	require.NoError(t, err)
	_, _, found, err = repo.LockOfflineTry(ctx, d.ID())
	require.NoError(t, err)
	assert.False(t, found, "its worker reconnected")
}

// Two teardowns of one schema at the same moment write one drop: the second
// waits for the first's transaction, then finds its drop under way.
func TestRepo_LockSchemaDrop_SerialisesTwoTeardownsOfOneSchema(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	first, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = first.Rollback() }()
	busy, err := postgres.NewDeploymentsRepository(first, testLogger()).LockSchemaDrop(ctx, "acme", "_candidate_rel_twice")
	require.NoError(t, err)
	require.False(t, busy)
	d, err := model.NewWorkerJob(model.ModeSchemaDrop, command.WorkerJob{TenantID: "acme", ReleaseID: "rel-twice",
		CandidateSchema: "_candidate_rel_twice", Try: 1}, time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(first, testLogger()).Add(ctx, d))

	second := make(chan bool, 1)
	go func() {
		tx, err := db.Beginx()
		if err != nil {
			second <- false
			return
		}
		defer func() { _ = tx.Rollback() }()
		b, err := postgres.NewDeploymentsRepository(tx, testLogger()).LockSchemaDrop(ctx, "acme", "_candidate_rel_twice")
		second <- err == nil && b
	}()
	select {
	case <-second:
		t.Fatal("the second teardown did not wait for the first")
	case <-time.After(300 * time.Millisecond):
	}
	// globex's schema of the same name lies in globex's own warehouse: its
	// teardown neither waits for acme's nor finds acme's drop under way.
	globex, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = globex.Rollback() }()
	busy, err = postgres.NewDeploymentsRepository(globex, testLogger()).LockSchemaDrop(ctx, "globex", "_candidate_rel_twice")
	require.NoError(t, err)
	assert.False(t, busy, "another tenant's drop of a schema of the same name is another schema's")
	require.NoError(t, first.Commit())
	assert.True(t, <-second, "the second teardown finds the first's drop under way")
}

// legRow stores one row of a release check's leg of mode for tenant acme.
func legRow(t *testing.T, repo interface {
	Add(context.Context, *model.Deployment) error
}, mode model.Mode, cmd command.ValidationDeployTask) {
	t.Helper()
	cmd.TenantID = "acme"
	cmd.JobName = string(mode) + "-" + uuid.NewString()[:8]
	var d *model.Deployment
	switch mode {
	case model.ModeCompile:
		d = model.NewCompileDeployment(cmd, nil, time.Now())
	case model.ModeSeedBuild:
		d = model.NewSeedBuildDeployment(cmd, nil, time.Now())
	default:
		d = model.NewValidationDeployment(cmd, nil, time.Now(), false)
	}
	require.NoError(t, repo.Add(context.Background(), d))
}

// The drop of a candidate schema runs with the login of the project whose
// release check created it: the project the schema create names, and the
// releasing project a leg's row names when no schema create remains.
func TestRepo_CandidateSchemaOwner_IsTheReleasingProject(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	ctx := context.Background()

	created := "rel-" + uuid.NewString()[:8]
	legRow(t, repo, model.ModeValidation, command.ValidationDeployTask{ReleaseID: created, NodeID: "model.crm.accounts",
		ProjectName: "crm", ReleaseProject: "sales"})
	create, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "acme", Project: "sales", ReleaseID: created,
		CandidateSchema: "_candidate_" + created, Gates: "validation", Try: 1}, time.Now())
	require.NoError(t, err)
	require.NoError(t, repo.Add(ctx, create))
	project, found, err := repo.CandidateSchemaOwner(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: created})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "sales", project, "the releasing project, not the project of a node it validated")
	_, found, err = repo.CandidateSchemaOwner(ctx, model.ReleaseCheckKey{TenantID: "globex", ReleaseID: created})
	require.NoError(t, err)
	assert.False(t, found, "globex's release check of the same release id used no candidate schema here")

	legsOnly := "rel-" + uuid.NewString()[:8]
	legRow(t, repo, model.ModeSeedBuild, command.ValidationDeployTask{ReleaseID: legsOnly, NodeID: "seed.crm.regions",
		ProjectName: "crm", ReleaseProject: "sales"})
	project, found, err = repo.CandidateSchemaOwner(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: legsOnly})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "sales", project)

	_, found, err = repo.CandidateSchemaOwner(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-" + uuid.NewString()[:8]})
	require.NoError(t, err)
	assert.False(t, found, "a release check with no row here created no schema here")
}

// A release check whose rows were written before they named the releasing
// project (one under way while the install was upgraded) has its schema
// dropped with the login of the project its compile compiled, which is the
// releasing project, and never with the project of a node it validated.
func TestRepo_CandidateSchemaOwner_ReadsAnOlderReleaseCheckFromItsCompile(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	ctx := context.Background()
	release := "rel-" + uuid.NewString()[:8]
	legRow(t, repo, model.ModeCompile, command.ValidationDeployTask{ReleaseID: release, NodeID: "sales", ProjectName: "sales"})
	create, err := model.NewWorkerJob(model.ModeSchemaCreate, command.WorkerJob{TenantID: "acme", ReleaseID: release,
		CandidateSchema: "_candidate_" + release, Gates: "validation", Try: 1}, time.Now())
	require.NoError(t, err)
	require.NoError(t, repo.Add(ctx, create))
	legRow(t, repo, model.ModeValidation, command.ValidationDeployTask{ReleaseID: release, NodeID: "model.crm.accounts", ProjectName: "crm"})

	project, found, err := repo.CandidateSchemaOwner(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: release})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "sales", project)
}

// The project a release check compiled is the one its newest compile row
// names; a release check with no compile, as a Python release's, has none.
func TestRepo_CompiledProject_IsTheProjectOfTheReleasesCompile(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	ctx := context.Background()
	release := "rel-" + uuid.NewString()[:8]
	legRow(t, repo, model.ModeValidation, command.ValidationDeployTask{ReleaseID: release, NodeID: "model.crm.accounts", ProjectName: "crm"})
	legRow(t, repo, model.ModeCompile, command.ValidationDeployTask{ReleaseID: release, NodeID: "sales", ProjectName: "sales"})

	project, found, err := repo.CompiledProject(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: release})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, "sales", project, "the compile's project, not a validated node's")
	_, found, err = repo.CompiledProject(ctx, model.ReleaseCheckKey{TenantID: "globex", ReleaseID: release})
	require.NoError(t, err)
	assert.False(t, found, "globex's release check of the same release id compiled nothing")

	_, found, err = repo.CompiledProject(ctx, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-" + uuid.NewString()[:8]})
	require.NoError(t, err)
	assert.False(t, found)
}
