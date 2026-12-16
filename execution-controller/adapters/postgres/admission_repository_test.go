//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// seedProduction inserts a pending production row of run runID, due at due.
func seedProduction(t *testing.T, db *sqlx.DB, runID uuid.UUID, due time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id)
		VALUES ($1, $2, $3, '{}'::jsonb, $4, 'default')`, id, uuid.New(), runID, due)
	require.NoError(t, err)
	return id
}

// seedCandidate inserts a pending validation row of release releaseID, due at due.
func seedCandidate(t *testing.T, db *sqlx.DB, releaseID string, due time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, mode, release_id, node_id, next_attempt_at, tenant_id)
		VALUES ($1, $2, $3, '{}'::jsonb, 'validation', $4, $5, $6, 'default')`,
		id, uuid.New(), uuid.New(), releaseID, uuid.NewString(), due)
	require.NoError(t, err)
	return id
}

func setStatus(t *testing.T, db *sqlx.DB, id uuid.UUID, status string, changedAgo time.Duration) {
	t.Helper()
	_, err := db.Exec(`UPDATE deployments SET status = $2, state_changed_at = NOW() - make_interval(secs => $3) WHERE id = $1`,
		id, status, changedAgo.Seconds())
	require.NoError(t, err)
}

func statusOf(t *testing.T, db *sqlx.DB, id uuid.UUID) string {
	t.Helper()
	var s string
	require.NoError(t, db.Get(&s, `SELECT status FROM deployments WHERE id = $1`, id))
	return s
}

func TestAdmission_ReserveNext_FairOrder(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	runA, runB := uuid.New(), uuid.New()
	a1 := seedProduction(t, db, runA, now.Add(-10*time.Minute))
	a2 := seedProduction(t, db, runA, now.Add(-9*time.Minute))
	seedProduction(t, db, runA, now.Add(-8*time.Minute))
	b1 := seedProduction(t, db, runB, now.Add(-2*time.Minute))
	seedProduction(t, db, runB, now.Add(-1*time.Minute))
	r1 := seedCandidate(t, db, "rel-fair", now.Add(-5*time.Minute))
	r2 := seedCandidate(t, db, "rel-fair", now.Add(-4*time.Minute))
	notDue := seedProduction(t, db, uuid.New(), now.Add(time.Hour))

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 4, anyRoom)
	require.NoError(t, err)
	// Lanes alternate, the row due first going first in each turn (a1, r1, then
	// r2, b1); in production, run B takes its first turn before run A's second,
	// although A's rows are older.
	assert.ElementsMatch(t, []uuid.UUID{r1, a1, r2, b1}, ids)
	for _, id := range ids {
		assert.Equal(t, "reserved", statusOf(t, db, id))
	}
	assert.Equal(t, "pending", statusOf(t, db, a2))
	assert.Equal(t, "pending", statusOf(t, db, notDue), "a row whose next attempt is not due waits")
}

// A fenced run's pending rows are never due: the claim takes no Job capacity for
// them, and the rows of every other run and release are claimed as before.
func TestReserveNext_SkipsAFencedRunsRows(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	fenced, open := uuid.New(), uuid.New()
	f1 := seedProduction(t, db, fenced, now.Add(-10*time.Minute))
	f2 := seedProduction(t, db, fenced, now.Add(-9*time.Minute))
	o1 := seedProduction(t, db, open, now.Add(-time.Minute))
	c1 := seedCandidate(t, db, "rel-fence", now.Add(-time.Minute))
	_, err := db.Exec(`INSERT INTO cancelled_runs (run_id) VALUES ($1)`, fenced)
	require.NoError(t, err)

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 10, anyRoom)

	require.NoError(t, err)
	assert.ElementsMatch(t, []uuid.UUID{o1, c1}, ids)
	assert.Equal(t, "pending", statusOf(t, db, f1))
	assert.Equal(t, "pending", statusOf(t, db, f2))
}

func TestAdmission_LockScope_SerialisesClaimers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()

	tx1, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx1.Rollback() }()
	require.NoError(t, postgres.NewAdmissionRepository(tx1, testLogger()).LockScope(ctx, model.ScopeGlobal))

	locked := make(chan error, 1)
	go func() {
		tx2, err := db.BeginTxx(ctx, nil)
		if err != nil {
			locked <- err
			return
		}
		defer func() { _ = tx2.Rollback() }()
		locked <- postgres.NewAdmissionRepository(tx2, testLogger()).LockScope(ctx, model.ScopeGlobal)
	}()

	select {
	case <-locked:
		t.Fatal("a second claimer took the scope while the first held it")
	case <-time.After(500 * time.Millisecond):
	}
	require.NoError(t, tx1.Commit())
	select {
	case err := <-locked:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the second claimer never got the scope")
	}
}

func TestAdmission_LockScope_MissingScopeFails(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	err := postgres.NewAdmissionRepository(db, testLogger()).LockScope(context.Background(), "tenant-without-a-record")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no capacity record")
}

func TestAdmission_LoadReserved_SkipsLockedAndNonReserved(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	id := seedProduction(t, db, uuid.New(), time.Now())

	_, err := postgres.NewAdmissionRepository(db, testLogger()).LoadReserved(ctx, id)
	require.ErrorIs(t, err, sql.ErrNoRows, "a pending row is not launched")

	setStatus(t, db, id, "reserved", 0)
	tx1, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx1.Rollback() }()
	dep, err := postgres.NewAdmissionRepository(tx1, testLogger()).LoadReserved(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, model.StatusReserved, dep.Status())

	_, err = postgres.NewAdmissionRepository(db, testLogger()).LoadReserved(ctx, id)
	require.ErrorIs(t, err, sql.ErrNoRows, "a row another launcher holds is skipped")
}

func TestAdmission_ReturnStaleReserved(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	staleReserved := seedProduction(t, db, uuid.New(), time.Now())
	setStatus(t, db, staleReserved, "reserved", 5*time.Minute)
	setStatus(t, db, seedProduction(t, db, uuid.New(), time.Now()), "reserved", 10*time.Second)
	setStatus(t, db, seedProduction(t, db, uuid.New(), time.Now()), "running", 5*time.Minute)

	returned, err := postgres.NewAdmissionRepository(db, testLogger()).ReturnStaleReserved(ctx, 2*time.Minute)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{staleReserved}, returned)
	assert.Equal(t, "pending", statusOf(t, db, staleReserved), "a stale reservation gives its Job capacity back")
}

func TestAdmission_ReturnStaleReserved_SkipsAReservationBeingLaunched(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	id := seedProduction(t, db, uuid.New(), time.Now())
	setStatus(t, db, id, "reserved", 5*time.Minute)

	tx, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = postgres.NewAdmissionRepository(tx, testLogger()).LoadReserved(ctx, id) // a launcher holds it
	require.NoError(t, err)

	returned, err := postgres.NewAdmissionRepository(db, testLogger()).ReturnStaleReserved(ctx, 2*time.Minute)
	require.NoError(t, err)
	assert.Empty(t, returned, "a reservation a launcher holds is not taken from it")
}

func TestRepo_ProductionOutcomeSurvivesAReload(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())

	cmd := validCmd()
	cmd.JobName = "dbt-public-orders-outcome"
	dep := model.NewDeployment(cmd, nil, time.Now())
	require.NoError(t, repo.Add(ctx, dep))
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	require.NoError(t, dep.Finish("ok", time.Now()))
	require.NoError(t, repo.Save(ctx, dep))

	got, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	require.NoError(t, err)
	require.True(t, found)
	assert.True(t, got.HasOutcome(), "a reloaded row keeps the outcome it recorded")
	assert.Equal(t, "ok", got.Outcome())
	assert.Equal(t, model.StatusDone, got.Status())
}

// An attempt's facts, the time its stop was asked for and the terminating
// status survive a reload, and a terminating row still counts against Job
// capacity.
func TestRepo_FactsAndTerminatingSurviveAReload(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())

	cmd := validCmd()
	cmd.JobName = "dbt-public-orders-terminating"
	dep := model.NewDeployment(cmd, nil, time.Now())
	require.NoError(t, repo.Add(ctx, dep))
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	started := time.Date(2026, 10, 20, 23, 1, 24, 0, time.UTC)
	dep.Observe(model.AttemptFacts{StartedAt: &started, LogKey: "logs/x.log",
		Reason: pkgmodel.FailureReasonStartTimeout, Message: "not started after 15m0s"})
	stopped := time.Date(2026, 10, 20, 23, 2, 0, 0, time.UTC)
	err := dep.Stop(stopped)
	require.NoError(t, err)
	require.NoError(t, repo.Save(ctx, dep))

	got, found, err := repo.LoadByTaskAttempt(ctx, cmd.TaskID, cmd.Attempt)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, model.StatusTerminating, got.Status())
	require.NotNil(t, got.Facts().StopRequestedAt)
	assert.True(t, stopped.Equal(*got.Facts().StopRequestedAt))
	require.NotNil(t, got.Facts().StartedAt)
	assert.True(t, started.Equal(*got.Facts().StartedAt))
	assert.Equal(t, "logs/x.log", got.Facts().LogKey)
	assert.Equal(t, pkgmodel.FailureReasonStartTimeout, got.Facts().Reason)
	assert.Equal(t, "not started after 15m0s", got.Facts().Message)

	var class string
	require.NoError(t, db.Get(&class, `SELECT facts->>'failure_class' FROM deployments WHERE id = $1`, dep.ID()))
	assert.Equal(t, "timeout", class)

	held, err := postgres.NewAdmissionRepository(db, testLogger()).HeldByTenant(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{dep.TenantID(): 1}, held, "a terminating row counts against Job capacity")
}

// A row whose attempt was never observed stores no facts.
func TestRepo_UnobservedRowStoresNoFacts(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewDeploymentsRepository(db, testLogger())

	dep := model.NewDeployment(validCmd(), nil, time.Now())
	require.NoError(t, repo.Add(ctx, dep))
	require.NoError(t, dep.Reserve())
	require.NoError(t, repo.Save(ctx, dep))

	var facts sql.NullString
	require.NoError(t, db.Get(&facts, `SELECT facts::text FROM deployments WHERE id = $1`, dep.ID()))
	assert.False(t, facts.Valid, "facts stay NULL until something is observed")
}

// seedProductionOf inserts a pending production row of tenant and run runID,
// due at due.
func seedProductionOf(t *testing.T, db *sqlx.DB, tenant string, runID uuid.UUID, due time.Time) uuid.UUID {
	t.Helper()
	id := seedProduction(t, db, runID, due)
	_, err := db.Exec(`UPDATE deployments SET tenant_id = $2 WHERE id = $1`, id, tenant)
	require.NoError(t, err)
	return id
}

// seedCandidateOf inserts a pending validation row of tenant and release
// releaseID, due at due.
func seedCandidateOf(t *testing.T, db *sqlx.DB, tenant, releaseID string, due time.Time) uuid.UUID {
	t.Helper()
	id := seedCandidate(t, db, releaseID, due)
	_, err := db.Exec(`UPDATE deployments SET tenant_id = $2 WHERE id = $1`, id, tenant)
	require.NoError(t, err)
	return id
}

// anyRoom lets a claim give every tenant as many rows as it asks for.
var anyRoom = model.ClaimRooms{Others: 1000}

func TestAdmission_HeldByTenant(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	for _, s := range []string{"pending", "blocked", "gated", "reserved", "starting", "running", "terminating", "done", "failed", "skipped"} {
		setStatus(t, db, seedProductionOf(t, db, "acme", uuid.New(), time.Now()), s, 0)
	}
	setStatus(t, db, seedProductionOf(t, db, "globex", uuid.New(), time.Now()), "running", 0)
	seedProductionOf(t, db, "initech", uuid.New(), time.Now())

	held, err := postgres.NewAdmissionRepository(db, testLogger()).HeldByTenant(context.Background())
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"acme": 4, "globex": 1}, held, "a tenant that holds no Job capacity is left out")
}

// takeOffering takes the lease of id's worker for a connection whose Hello
// offered capacity Jobs, and releases it when closed is set.
func takeOffering(t *testing.T, db *sqlx.DB, id workerconn.Identity, capacity uint32, closed bool) {
	t.Helper()
	repo := postgres.NewWorkerConnectionRepository(db)
	lease, _, err := repo.Take(context.Background(), workerconn.Taking{Identity: id, Instance: "ec-1", JobCapacity: capacity}, 45*time.Second)
	require.NoError(t, err)
	if closed {
		require.NoError(t, repo.Release(context.Background(), "ec-1", lease, workerconn.DisconnectWorkerClosed))
	}
}

// A tenant's offer is the Job capacity said in the last Hello of the worker a
// launch hands the tenant's work to: a connected worker before one with no
// connection. A Hello that named no capacity, and a removed worker, offer
// nothing.
func TestAdmission_WorkerOffers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	takeOffering(t, db, workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, 8, false)
	takeOffering(t, db, workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, 3, true)
	takeOffering(t, db, workerconn.Identity{TenantID: "globex", WorkerID: "worker"}, 0, false)
	takeOffering(t, db, workerconn.Identity{TenantID: "initech", WorkerID: "old"}, 40, true)
	takeOffering(t, db, workerconn.Identity{TenantID: "initech", WorkerID: "new"}, 5, false)
	umbrella := workerconn.Identity{TenantID: "umbrella", WorkerID: "worker"}
	takeOffering(t, db, umbrella, 9, false)
	removeWorker(t, db, umbrella)

	offers, err := postgres.NewAdmissionRepository(db, testLogger()).WorkerOffers(ctx)

	require.NoError(t, err)
	assert.Equal(t, map[string]int{"acme": 3, "initech": 5}, offers)
	worker, found, err := postgres.NewWorkerIntentRepository(db).WorkerOf(ctx, "initech")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "new", worker, "the offer is that of the worker a launch picks")
}

// A claim gives no tenant more rows than its room, and a tenant the rooms do
// not name up to Others.
func TestAdmission_ReserveNext_KeepsEachTenantWithinItsRoom(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	var acme, globex []uuid.UUID
	for i := range 5 {
		acme = append(acme, seedProductionOf(t, db, "acme", uuid.New(), now.Add(-time.Duration(10-i)*time.Minute)))
		globex = append(globex, seedProductionOf(t, db, "globex", uuid.New(), now.Add(-time.Duration(10-i)*time.Minute)))
	}
	initech := seedProductionOf(t, db, "initech", uuid.New(), now.Add(-time.Minute))
	rooms := model.ClaimRooms{Tenants: []model.TenantRoom{{Tenant: "acme", Room: 2}, {Tenant: "globex", Held: 7, Room: 0}}, Others: 1}

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 50, rooms)

	require.NoError(t, err)
	assert.ElementsMatch(t, []uuid.UUID{acme[0], acme[1], initech}, ids)
}

// Tenants take turns by the Jobs each holds: the k-th due row of a tenant that
// holds h Jobs ranks h+k, so the tenant holding fewer goes first, and a tie
// goes to the row due first.
func TestAdmission_ReserveNext_ServesTheTenantHoldingFewerFirst(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	var acme, globex []uuid.UUID
	for i := range 3 {
		acme = append(acme, seedProductionOf(t, db, "acme", uuid.New(), now.Add(-time.Duration(20-i)*time.Minute)))
		globex = append(globex, seedProductionOf(t, db, "globex", uuid.New(), now.Add(-time.Duration(10-i)*time.Minute)))
	}
	repo := postgres.NewAdmissionRepository(db, testLogger())
	rooms := model.ClaimRooms{Tenants: []model.TenantRoom{{Tenant: "acme", Held: 1, Room: 10}, {Tenant: "globex", Room: 10}}, Others: 10}

	ids, err := repo.ReserveNext(context.Background(), 3, rooms)

	require.NoError(t, err)
	// globex's first row ranks 1; acme's first, older than globex's second,
	// ties it at 2 and goes first.
	assert.ElementsMatch(t, []uuid.UUID{globex[0], acme[0], globex[1]}, ids)
}

// A room or a Job share beyond a 32-bit integer, which the settings accept,
// still claims: the counts are compared as bigint.
func TestAdmission_ReserveNext_TakesRoomsBeyondA32BitInteger(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	acme := seedProductionOf(t, db, "acme", uuid.New(), now.Add(-time.Minute))
	globex := seedProductionOf(t, db, "globex", uuid.New(), now.Add(-time.Minute))
	rooms := model.ClaimRooms{Tenants: []model.TenantRoom{{Tenant: "acme", Held: 3_000_000_000, Room: 3_000_000_000}}, Others: 3_000_000_000}

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 50, rooms)

	require.NoError(t, err)
	assert.ElementsMatch(t, []uuid.UUID{acme, globex}, ids)
}

// With several tenants, each keeps its own fair order among its rows: its
// runs take turns, and its production and candidate rows alternate.
func TestAdmission_ReserveNext_KeepsEachTenantsOwnOrder(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	runA, runB := uuid.New(), uuid.New()
	a1 := seedProductionOf(t, db, "acme", runA, now.Add(-10*time.Minute))
	seedProductionOf(t, db, "acme", runA, now.Add(-9*time.Minute))
	b1 := seedProductionOf(t, db, "acme", runB, now.Add(-time.Minute))
	g1 := seedProductionOf(t, db, "globex", uuid.New(), now.Add(-8*time.Minute))
	seedProductionOf(t, db, "globex", uuid.New(), now.Add(-7*time.Minute))
	c1 := seedCandidateOf(t, db, "globex", "rel-globex", now.Add(-time.Minute))
	rooms := model.ClaimRooms{Tenants: []model.TenantRoom{{Tenant: "acme", Room: 2}, {Tenant: "globex", Room: 2}}}

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 50, rooms)

	require.NoError(t, err)
	// acme: run B takes its first turn before run A's second, although A's
	// rows are older. globex: its candidate row alternates with its oldest
	// production row.
	assert.ElementsMatch(t, []uuid.UUID{a1, b1, g1, c1}, ids)
}

// When one row fits, the row that has waited longest goes first, whichever
// lane it is in: a claim that frees one place at a time never leaves a
// production row waiting behind candidate rows that keep coming due.
func TestAdmission_ReserveNext_TheRowWaitingLongestGoesFirstWhenOneFits(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	production := seedProduction(t, db, uuid.New(), now.Add(-10*time.Minute))
	seedCandidate(t, db, "rel-busy", now.Add(-5*time.Minute))
	seedCandidate(t, db, "rel-busy", now.Add(-4*time.Minute))

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 1, anyRoom)

	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{production}, ids)
}

// A seed load whose dependents drop holds Job capacity is not counted: its
// Job has ended, and the drop runs in its place.
func TestAdmission_HeldByTenant_CountsASeedLoadAndItsDropAsOneJob(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	load := seedProductionOf(t, db, "acme", uuid.New(), time.Now())
	setStatus(t, db, load, "running", 0)
	drop, err := model.NewWorkerJob(model.ModeDependentsDrop, command.WorkerJob{TenantID: "acme", Project: "shop",
		DropFor: load.String(), Schema: "public", Table: "regions", Objects: []string{"public.v_regions"}, Try: 1}, time.Now())
	require.NoError(t, err)
	require.NoError(t, postgres.NewDeploymentsRepository(db, testLogger()).Add(ctx, drop))
	setStatus(t, db, drop.ID(), "starting", 0)
	setStatus(t, db, seedProductionOf(t, db, "acme", uuid.New(), time.Now()), "running", 0)

	held, err := postgres.NewAdmissionRepository(db, testLogger()).HeldByTenant(ctx)

	require.NoError(t, err)
	assert.Equal(t, map[string]int{"acme": 2}, held, "the drop and the other running attempt")
}

// When one row fits and a candidate row has waited longer than every
// production row, the candidate row goes first.
func TestAdmission_ReserveNext_AnOlderCandidateRowGoesFirstWhenOneFits(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	now := time.Now()
	seedProduction(t, db, uuid.New(), now.Add(-5*time.Minute))
	candidate := seedCandidate(t, db, "rel-old", now.Add(-10*time.Minute))

	ids, err := postgres.NewAdmissionRepository(db, testLogger()).ReserveNext(context.Background(), 1, anyRoom)

	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{candidate}, ids)
}
