//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// takeLease gives acmeWorker a lease held by instance ec-1.
func takeLease(t *testing.T, db *sqlx.DB) workerconn.Lease {
	t.Helper()
	lease, _, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(),
		workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
	return lease
}

// handedAttempt stores an attempt of tenant acme handed to acmeWorker and
// returns its deployment.
func handedAttempt(t *testing.T, db *sqlx.DB) *model.Deployment {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	cmd := validCmd()
	cmd.TenantID = acmeWorker.TenantID
	d := model.NewDeployment(cmd, nil, time.Now())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acmeWorker.WorkerID, time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
	return d
}

func runIntent(d *model.Deployment) workerconn.RunIntent {
	return workerconn.RunIntent{Identity: acmeWorker, Attempt: d.ID(), StartBy: *d.StartBy(),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask}}}
}

func addRun(t *testing.T, db *sqlx.DB, d *model.Deployment) {
	t.Helper()
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddRun(context.Background(), runIntent(d)))
}

func numbers(in []workerconn.RunIntent) []uint64 {
	out := make([]uint64, len(in))
	for i, x := range in {
		out[i] = x.Number
	}
	return out
}

// The tenant's attempts go to its worker that is not removed.
func TestWorkerIntents_WorkerOfNamesTheTenantsWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerIntentRepository(db)

	_, found, err := repo.WorkerOf(ctx, "acme")
	require.NoError(t, err)
	assert.False(t, found, "a tenant with no worker")

	takeLease(t, db)
	worker, found, err := repo.WorkerOf(ctx, "acme")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "worker", worker)

	_, err = db.Exec(`INSERT INTO worker_removals (tenant_id, worker_id) VALUES ('acme', 'worker')`)
	require.NoError(t, err)
	_, found, err = repo.WorkerOf(ctx, "acme")
	require.NoError(t, err)
	assert.False(t, found, "a removed worker runs nothing")
}

// Intents are numbered when they are sent, oldest first, without gaps, and a
// number once given stays; a listing above a number leaves out what the
// worker already acted on.
func TestWorkerIntents_NumbersWithoutGaps(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	first, second := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, first)
	addRun(t, db, second)
	sender := postgres.NewWorkerIntentSender(db)

	sent, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2}, numbers(sent))
	assert.Equal(t, first.ID(), sent[0].Attempt)
	assert.Equal(t, first.JobName(), sent[0].Recipe.Job.Name, "the recipe travels with the intent")
	assert.WithinDuration(t, *first.StartBy(), sent[0].StartBy, time.Millisecond)

	again, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	assert.Equal(t, []uint64{1, 2}, numbers(again), "an intent keeps its number")

	third := handedAttempt(t, db)
	addRun(t, db, third)
	later, err := sender.NumberAndList(ctx, "ec-1", lease, 2)
	require.NoError(t, err)
	assert.Equal(t, []uint64{3}, numbers(later))

	// Deleting old attempts deletes their intents; numbers keep rising.
	_, err = db.Exec(`DELETE FROM deployments`)
	require.NoError(t, err)
	fourth := handedAttempt(t, db)
	addRun(t, db, fourth)
	last, err := sender.NumberAndList(ctx, "ec-1", lease, 3)
	require.NoError(t, err)
	assert.Equal(t, []uint64{4}, numbers(last))
}

// Only the instance that holds the worker's lease, at its epoch, numbers
// intents.
func TestWorkerIntents_OnlyTheLeaseHolderNumbers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	addRun(t, db, handedAttempt(t, db))
	sender := postgres.NewWorkerIntentSender(db)

	_, err := sender.NumberAndList(ctx, "ec-2", lease, 0)
	assert.True(t, errors.Is(err, workerconn.ErrLeaseLost), "another instance: %v", err)
	stale := lease
	stale.Epoch--
	_, err = sender.NumberAndList(ctx, "ec-1", stale, 0)
	assert.True(t, errors.Is(err, workerconn.ErrLeaseLost), "an older epoch: %v", err)

	sent, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	assert.Equal(t, []uint64{1}, numbers(sent), "the refused tries numbered nothing")
}

// An intent with no number can be withdrawn and is never sent; a numbered
// one cannot.
func TestWorkerIntents_WithdrawsOnlyAnUnsentRun(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	unsent, sentAttempt := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, sentAttempt)
	sender := postgres.NewWorkerIntentSender(db)
	_, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	addRun(t, db, unsent)
	repo := postgres.NewWorkerIntentRepository(db)

	withdrawn, err := repo.WithdrawUnsentRun(ctx, unsent.ID(), workerconn.WithdrawnRunCancelled)
	require.NoError(t, err)
	assert.True(t, withdrawn)
	withdrawn, err = repo.WithdrawUnsentRun(ctx, sentAttempt.ID(), workerconn.WithdrawnRunCancelled)
	require.NoError(t, err)
	assert.False(t, withdrawn, "a numbered intent was sent")

	listed, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	assert.Equal(t, []uint64{1}, numbers(listed), "the withdrawn intent got no number")
}

// A Run is never sent again for an attempt that already has an answer.
func TestWorkerIntents_ListsNoAnsweredAttempt(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	answered, open := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, answered)
	addRun(t, db, open)
	_, err := answered.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:aa"})
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Save(ctx, answered))

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, open.ID(), listed[0].Attempt)
}

// The saved "done up to" only rises.
func TestWorkerIntents_DoneUpToOnlyRises(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	takeLease(t, db)
	repo := postgres.NewWorkerIntentRepository(db)
	require.NoError(t, repo.SaveDoneUpTo(ctx, acmeWorker, 7))
	require.NoError(t, repo.SaveDoneUpTo(ctx, acmeWorker, 3))
	assert.Equal(t, int64(7), readLease(t, db, acmeWorker).DoneUpTo)
}

// An attempt handed to the worker keeps its worker, start-by time and exit
// record across a save and a load.
func TestDeployments_KeepTheWorkerAssignment(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	d := handedAttempt(t, db)
	_, err := d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingOutOfMemory, Digest: "sha256:cc"})
	require.NoError(t, err)
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	require.NoError(t, repo.Save(ctx, d))

	back, err := repo.LoadForWorker(ctx, d.ID())
	require.NoError(t, err)
	assert.Equal(t, "worker", back.WorkerID())
	assert.WithinDuration(t, *d.StartBy(), *back.StartBy(), time.Millisecond)
	assert.Equal(t, pkgmodel.WorkerEndingOutOfMemory, back.ExitEnding())
	assert.Equal(t, "sha256:cc", back.ExitDigest())

	_, err = repo.LoadForWorker(ctx, uuid.New())
	assert.Error(t, err)
}
