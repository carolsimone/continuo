//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// handOver stores d, then hands it to the worker "worker" until startBy, as a
// schema Job or a view probe is handed over in the transaction that decides it.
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

// A try of the view probe names the attempt it probes for, the seed's node
// and the views, and no release.
func TestRepo_AViewProbeRoundTrips(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	job := command.WorkerJob{TenantID: "acme", ProbeOf: uuid.NewString(), NodeID: "analytics.fx_rates",
		Views: []string{"reporting.fx_daily", "reporting.fx_weekly"}, Try: 1, JobName: "probe-prod-fx-rates-1"}
	d, err := model.NewWorkerJob(model.ModeViewProbe, job, time.Now())
	require.NoError(t, err)
	handOver(t, repo, d, time.Now().Add(time.Minute))

	got, err := repo.LoadForWorker(context.Background(), d.ID())
	require.NoError(t, err)
	assert.Equal(t, model.ModeViewProbe, got.Mode())
	assert.Equal(t, job, got.WorkerJob())
	assert.Equal(t, "worker", got.WorkerID())
}

// A task's command is no worker Job: NewWorkerJob refuses every other mode.
func TestNewWorkerJob_RefusesAModeThatIsNoWorkerJob(t *testing.T) {
	_, err := model.NewWorkerJob(model.ModeValidation, command.WorkerJob{TenantID: "acme"}, time.Now())
	require.Error(t, err)
}
