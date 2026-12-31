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
func takeLease(t testing.TB, db *sqlx.DB) workerconn.Lease {
	t.Helper()
	lease, err := postgres.NewWorkerConnectionRepository(db).Take(context.Background(),
		workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, 45*time.Second)
	require.NoError(t, err)
	return lease
}

// handedAttempt stores an attempt of tenant acme handed to acmeWorker and
// returns its deployment.
func handedAttempt(t testing.TB, db *sqlx.DB) *model.Deployment {
	t.Helper()
	cmd := validCmd()
	cmd.TenantID = acmeWorker.TenantID
	d := model.NewDeployment(cmd, nil, time.Now())
	handToAcmeWorker(t, db, d)
	return d
}

// handToAcmeWorker stores d and hands it to acmeWorker.
func handToAcmeWorker(t testing.TB, db *sqlx.DB, d *model.Deployment) {
	t.Helper()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	require.NoError(t, repo.Add(ctx, d))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker(acmeWorker.WorkerID, time.Now().Add(15*time.Minute)))
	require.NoError(t, repo.Save(ctx, d))
}

func runIntent(d *model.Deployment) workerconn.RunIntent {
	return workerconn.RunIntent{Identity: acmeWorker, Attempt: d.ID(), StartBy: *d.StartBy(),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: d.JobName(), Kind: recipe.KindTask}}}
}

func addRun(t testing.TB, db *sqlx.DB, d *model.Deployment) {
	t.Helper()
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddRun(context.Background(), runIntent(d)))
}

func numbers(in []workerconn.Intent) []uint64 {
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
	assert.Equal(t, workerconn.TenantWorker{ID: "worker"}, worker, "a connection that recorded no protocol")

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

	withdrawn, err := repo.WithdrawUnsentRun(ctx, unsent.ID(), pkgmodel.IntentWithdrawalReasonRunCancelled)
	require.NoError(t, err)
	assert.True(t, withdrawn)
	withdrawn, err = repo.WithdrawUnsentRun(ctx, sentAttempt.ID(), pkgmodel.IntentWithdrawalReasonRunCancelled)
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

// An attempt answered after its Run was numbered is not sent again when the
// worker's "done up to" lags below that Run's number, as it does after the
// worker lost the Progress that carried it.
func TestWorkerIntents_ALaggingNumberNeverSendsAnAnsweredRunAgain(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	answered, open := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, answered)
	addRun(t, db, open)
	sender := postgres.NewWorkerIntentSender(db)
	sent, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 2}, numbers(sent))

	_, err = answered.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:aa"})
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Save(ctx, answered))

	lagging, err := sender.NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, lagging, 1, "the worker's done up to is 0, below both numbers")
	assert.Equal(t, open.ID(), lagging[0].Attempt)
	assert.Equal(t, uint64(2), lagging[0].Number, "the open attempt's Run keeps its number")
}

// A Stop is sent for an attempt that already ended, which is what a Stop is
// for: the attempt's Job may still run in the worker's cluster. It keeps its
// place in the order after the Run it follows.
func TestWorkerIntents_AStopIsSentForAnAttemptThatEnded(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	d := handedAttempt(t, db)
	addRun(t, db, d)
	repo := postgres.NewWorkerIntentRepository(db)
	require.NoError(t, repo.AddStop(ctx, acmeWorker, d.ID()))
	_, err := d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingVanished, Digest: "sha256:bb"})
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Save(ctx, d))

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, listed, 1, "the Run of an answered attempt is not sent; its Stop is")
	assert.Equal(t, workerconn.IntentKindStop, listed[0].Kind)
	assert.Equal(t, uint64(2), listed[0].Number, "the Run took number 1 when it was numbered")
	assert.Equal(t, d.ID(), listed[0].Attempt)
	assert.True(t, listed[0].StartBy.IsZero(), "a Stop carries no start-by time")
	assert.Empty(t, listed[0].Recipe.Job.Name, "a Stop carries no recipe")
}

// An intent is about an attempt of its worker's own tenant: one written for
// globex's worker that names acme's attempt is refused, so no worker can be
// sent another tenant's Run, Stop, Claim or StopRun, whatever the code that
// writes it does.
func TestWorkerIntents_AnIntentNamesOnlyAnAttemptOfItsWorkersTenant(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	d := handedAttempt(t, db)
	globex := workerconn.Identity{TenantID: "globex", WorkerID: acmeWorker.WorkerID}
	repo := postgres.NewWorkerIntentRepository(db)

	run := runIntent(d)
	run.Identity = globex
	assert.Error(t, repo.AddRun(ctx, run), "a Run")
	assert.Error(t, repo.AddStop(ctx, globex, d.ID()), "a Stop")
	assert.Error(t, repo.AddClaim(ctx, globex, d.ID()), "a Claim")
	assert.Error(t, repo.AddStopRun(ctx, globex, uuid.New(), []uuid.UUID{uuid.New(), d.ID()}), "a StopRun")

	var written int
	require.NoError(t, db.Get(&written, `SELECT count(*) FROM worker_intents
		WHERE tenant_id = 'globex' OR deployment_id = $1 OR $1 = ANY(attempts)`, d.ID()))
	assert.Zero(t, written)

	// acme's own worker is still written each.
	require.NoError(t, repo.AddRun(ctx, runIntent(d)))
	require.NoError(t, repo.AddStop(ctx, acmeWorker, d.ID()))
	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, uuid.New(), []uuid.UUID{uuid.New(), d.ID()}),
		"a StopRun may name an attempt execution-controller holds no row of")
}

// A Claim is sent while its attempt awaits its result, and written once.
func TestWorkerIntents_AClaimIsSentWhileTheAttemptAwaitsItsResult(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	waiting, answered := handedAttempt(t, db), handedAttempt(t, db)
	repo := postgres.NewWorkerIntentRepository(db)
	require.NoError(t, repo.AddClaim(ctx, acmeWorker, waiting.ID()))
	require.NoError(t, repo.AddClaim(ctx, acmeWorker, waiting.ID()), "writing a Claim again changes nothing")
	require.NoError(t, repo.AddClaim(ctx, acmeWorker, answered.ID()))
	_, err := answered.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:cc"})
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Save(ctx, answered))

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, workerconn.IntentKindClaim, listed[0].Kind)
	assert.Equal(t, waiting.ID(), listed[0].Attempt)
	var rows int
	require.NoError(t, db.Get(&rows, `SELECT count(*) FROM worker_intents WHERE deployment_id = $1`, waiting.ID()))
	assert.Equal(t, 1, rows)
}

// A StopRun is numbered in its place among the worker's intents and sent with
// its run and the attempts it names, whatever state those attempts are in:
// its Jobs may still run in the worker's cluster. Writing it again while it is
// unsent adds the attempts it did not name; once it is sent, writing it again
// for an attempt no sent StopRun named writes a new StopRun, so that attempt
// still reaches the worker, and writing it for attempts a sent one named
// writes nothing, so a cancel run-controller repeats piles up no StopRuns.
func TestWorkerIntents_AStopRunIsSentWithItsRunAndAttempts(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	first, second := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, first)
	repo := postgres.NewWorkerIntentRepository(db)
	runID := uuid.New()
	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, runID, []uuid.UUID{first.ID()}))
	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, runID, []uuid.UUID{first.ID(), second.ID()}),
		"writing the StopRun again adds the attempts it did not name")
	_, err := first.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingStopped, Digest: "sha256:dd"})
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Save(ctx, first))

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, listed, 1, "the answered attempt's Run is not sent; the StopRun is")
	got := listed[0]
	assert.Equal(t, workerconn.IntentKindStopRun, got.Kind)
	assert.Equal(t, uint64(2), got.Number, "the Run took number 1")
	assert.Equal(t, runID, got.Run)
	assert.ElementsMatch(t, []uuid.UUID{first.ID(), second.ID()}, got.Attempts)
	assert.Equal(t, uuid.Nil, got.Attempt, "a StopRun names no single attempt")

	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, runID, []uuid.UUID{second.ID()}),
		"a cancel repeated for attempts a sent StopRun named writes nothing")
	later := uuid.New()
	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, runID, []uuid.UUID{later}))
	var rows int
	require.NoError(t, db.Get(&rows, `SELECT count(*) FROM worker_intents WHERE kind = 'stop_run' AND run_id = $1`, runID))
	assert.Equal(t, 2, rows, "a StopRun already sent is not changed: a new one is written")
	again, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)
	require.NoError(t, err)
	require.Len(t, again, 2)
	assert.ElementsMatch(t, []uuid.UUID{first.ID(), second.ID()}, again[0].Attempts, "a sent StopRun keeps what it named")
	assert.Equal(t, uint64(3), again[1].Number)
	assert.Equal(t, []uuid.UUID{later}, again[1].Attempts)

	// Attempts that two sent StopRuns named between them are named by no new
	// one; only the attempt none of them named is.
	last := uuid.New()
	require.NoError(t, repo.AddStopRun(ctx, acmeWorker, runID, []uuid.UUID{first.ID(), later, last}))
	newest, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 2)
	require.NoError(t, err)
	require.Len(t, newest, 2)
	assert.Equal(t, []uuid.UUID{last}, newest[1].Attempts)
}

// A transaction that must hold the worker's lease locks its row, and learns
// that the lease moved on when this instance no longer holds it at that epoch.
func TestWorkerIntents_HoldLeaseNamesALeaseThatMovedOn(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	repo := postgres.NewWorkerIntentRepository(db)

	require.NoError(t, repo.HoldLease(ctx, "ec-1", lease))
	assert.True(t, errors.Is(repo.HoldLease(ctx, "ec-2", lease), workerconn.ErrLeaseLost), "another instance")
	stale := lease
	stale.Epoch--
	assert.True(t, errors.Is(repo.HoldLease(ctx, "ec-1", stale), workerconn.ErrLeaseLost), "an older epoch")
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

// An attempt added already belonging to the worker, as a claimed one is, keeps
// its worker and its start-by time.
func TestDeployments_AnAddedClaimedAttemptKeepsItsWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	rebuilt := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	startBy := model.RebuiltStartBy(rebuilt)
	d := model.NewClaimedDeployment(validCmd(), nil, "worker", rebuilt)

	added, err := repo.AddAttempt(ctx, d)
	require.NoError(t, err)
	require.True(t, added)

	back, err := repo.LoadForWorker(ctx, d.ID())
	require.NoError(t, err)
	assert.Equal(t, "worker", back.WorkerID())
	require.NotNil(t, back.StartBy())
	assert.True(t, startBy.Equal(*back.StartBy()))
	assert.Equal(t, model.StatusStarting, back.Status())
	assert.True(t, back.AwaitsWorkerAcceptance())
}

// The attempts a worker accepted that still await their exit record are the
// ones locked for the end of its snapshot; the others are left out.
func TestDeployments_LockAcceptedOnWorkerListsOnlyAcceptedOpenAttempts(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())
	accepted, answered, other := handedAttempt(t, db), handedAttempt(t, db), handedAttempt(t, db)
	handedAttempt(t, db) // the worker never accepted this one
	for _, d := range []*model.Deployment{accepted, answered, other} {
		require.True(t, d.MarkAccepted(time.Now()))
	}
	_, err := answered.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:aa"})
	require.NoError(t, err)
	for _, d := range []*model.Deployment{accepted, answered, other} {
		require.NoError(t, repo.Save(ctx, d))
	}
	_, err = db.Exec(`UPDATE deployments SET worker_id = 'other-worker' WHERE id = $1`, other.ID())
	require.NoError(t, err)

	tx, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	got, err := postgres.NewDeploymentsRepository(tx, testLogger()).LockAcceptedOnWorker(ctx, acmeWorker.TenantID, acmeWorker.WorkerID)
	require.NoError(t, err)

	require.Len(t, got, 1)
	assert.Equal(t, accepted.ID(), got[0].ID())
}

// Two replicas that handle the same dispatch at once build the same record,
// since an attempt's id is a function of its task and number: exactly one
// inserts it, and the others are told it was stored already, with no error.
func TestDeployments_AConcurrentInsertOfTheSameAttemptStoresItOnce(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	cmd := validCmd()
	const replicas = 8

	added := make(chan bool, replicas)
	errs := make(chan error, replicas)
	start := make(chan struct{})
	for i := 0; i < replicas; i++ {
		go func() {
			<-start
			ok, err := postgres.NewDeploymentsRepository(db, testLogger()).AddAttempt(ctx, model.NewDeployment(cmd, nil, time.Now()))
			added <- ok
			errs <- err
		}()
	}
	close(start)
	stored := 0
	for i := 0; i < replicas; i++ {
		if <-added {
			stored++
		}
		require.NoError(t, <-errs)
	}

	assert.Equal(t, 1, stored)
	var rows int
	require.NoError(t, db.Get(&rows, `SELECT count(*) FROM deployments WHERE task_id = $1`, cmd.TaskID))
	assert.Equal(t, 1, rows)
}

// An intent is numbered above the number the worker says it acted on, however
// low the saved counter is: after the database was restored to an earlier point
// the worker keeps its own, higher, "done up to", and an intent numbered below
// it would be skipped as acted on, the Claim that recovers a lost record
// included.
func TestWorkerIntents_NumbersAboveTheWorkersDoneUpTo(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	d := handedAttempt(t, db)
	require.NoError(t, postgres.NewWorkerIntentRepository(db).AddClaim(ctx, acmeWorker, d.ID()))
	sender := postgres.NewWorkerIntentSender(db)

	sent, err := sender.NumberAndList(ctx, "ec-1", lease, 10)
	require.NoError(t, err)
	require.Equal(t, []uint64{11}, numbers(sent), "the Claim is numbered above what the worker acted on")

	later, last := handedAttempt(t, db), handedAttempt(t, db)
	addRun(t, db, later)
	addRun(t, db, last)
	next, err := sender.NumberAndList(ctx, "ec-1", lease, 11)
	require.NoError(t, err)
	assert.Equal(t, []uint64{12, 13}, numbers(next), "the counter went up with it, without a gap")
}

// The Run of a task's attempt names the attempt, its release and the two
// moments run-controller stamps; the Run of any other Job, such as a release
// check leg's, runs no attempt of a task and names none.
func TestWorkerIntents_ARunNamesItsAttemptOfATask(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	lease := takeLease(t, db)
	ready := time.Date(2026, 12, 26, 8, 0, 0, 123456000, time.UTC)
	dispatched := ready.Add(3 * time.Second)
	cmd := validCmd()
	cmd.TenantID, cmd.Attempt, cmd.ReleaseID, cmd.TaskReadyAt, cmd.DispatchedAt = acmeWorker.TenantID, 2, "rel-9", &ready, &dispatched
	leg := validValidationCmd("rel-10", "model.sales.orders")
	leg.TenantID = acmeWorker.TenantID
	for _, d := range []*model.Deployment{model.NewDeployment(cmd, nil, time.Now()), model.NewValidationDeployment(leg, nil, time.Now(), false)} {
		handToAcmeWorker(t, db, d)
		addRun(t, db, d)
	}

	listed, err := postgres.NewWorkerIntentSender(db).NumberAndList(ctx, "ec-1", lease, 0)

	require.NoError(t, err)
	require.Len(t, listed, 2)
	assert.Equal(t, &workerconn.TaskAttempt{TenantID: "acme", ProjectName: "dbt", SchemaName: "public", TableName: "orders",
		ScheduleName: "daily", RunID: cmd.RunID, TaskID: cmd.TaskID, Number: 2, ReleaseID: "rel-9",
		TaskReadyAt: &ready, DispatchedAt: &dispatched}, listed[0].TaskAttempt)
	assert.Nil(t, listed[1].TaskAttempt)
}
