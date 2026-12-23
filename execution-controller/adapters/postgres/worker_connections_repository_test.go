//go:build integration

package postgres_test

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type leaseRow struct {
	HeldBy            *string    `db:"held_by_instance"`
	Epoch             int64      `db:"epoch"`
	ConnectedSince    *time.Time `db:"connected_since"`
	DisconnectedSince *time.Time `db:"disconnected_since"`
	FromAddress       *string    `db:"from_address"`
	ValidUntil        *time.Time `db:"valid_until"`
	DoneUpTo          int64      `db:"done_up_to"`
	Ready             bool       `db:"ready"`
	FailedCheck       *string    `db:"failed_check"`
}

func readLease(t *testing.T, db *sqlx.DB, id workerconn.Identity) leaseRow {
	t.Helper()
	var r leaseRow
	require.NoError(t, db.Get(&r, `SELECT held_by_instance, epoch, connected_since, disconnected_since, from_address,
		valid_until, done_up_to, ready, failed_check FROM worker_connections WHERE tenant_id = $1 AND worker_id = $2`,
		id.TenantID, id.WorkerID))
	return r
}

var acmeWorker = workerconn.Identity{TenantID: "acme", WorkerID: "worker"}

// The first connection of a worker creates its lease at epoch 1, held by the
// instance that took it and valid for the lease's duration by the database's
// clock; every later connection raises the epoch and keeps "done up to".
func TestWorkerConnections_TakeRaisesTheEpochAndNamesTheHolder(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)

	lease, dbNow, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1",
		FromAddress: "10.0.0.7:41234", CheckReport: workerconn.CheckReport{Ready: true}}, 45*time.Second)

	require.NoError(t, err)
	assert.Equal(t, workerconn.Lease{Identity: acmeWorker, Epoch: 1}, lease)
	row := readLease(t, db, acmeWorker)
	require.NotNil(t, row.HeldBy)
	assert.Equal(t, "ec-1", *row.HeldBy)
	assert.Equal(t, int64(1), row.Epoch)
	require.NotNil(t, row.ValidUntil)
	assert.WithinDuration(t, dbNow.Add(45*time.Second), *row.ValidUntil, time.Second)
	assert.Nil(t, row.DisconnectedSince)
	require.NotNil(t, row.FromAddress)
	assert.Equal(t, "10.0.0.7:41234", *row.FromAddress)
	assert.True(t, row.Ready)
	assert.Nil(t, row.FailedCheck)

	_, err = db.Exec(`UPDATE worker_connections SET done_up_to = 17`)
	require.NoError(t, err)
	lease, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2",
		FromAddress: "10.0.0.8:5000", CheckReport: workerconn.CheckReport{FailedCheck: "warehouse"}}, 45*time.Second)
	require.NoError(t, err)
	assert.Equal(t, workerconn.Lease{Identity: acmeWorker, Epoch: 2, DoneUpTo: 17}, lease)
	row = readLease(t, db, acmeWorker)
	assert.Equal(t, "ec-2", *row.HeldBy)
	assert.False(t, row.Ready)
	require.NotNil(t, row.FailedCheck)
	assert.Equal(t, "warehouse", *row.FailedCheck)
}

// One statement renews every lease an instance holds at its epoch; a lease a
// newer connection took is left as the newer holder wrote it.
func TestWorkerConnections_RenewMovesOnlyTheLeasesTheInstanceStillHolds(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	globex := workerconn.Identity{TenantID: "globex", WorkerID: "worker"}
	a, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Second)
	require.NoError(t, err)
	g, _, err := repo.Take(ctx, workerconn.Taking{Identity: globex, Instance: "ec-1"}, time.Second)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: globex, Instance: "ec-2"}, time.Second)
	require.NoError(t, err)

	dbNow, _, err := repo.Renew(ctx, "ec-1", []workerconn.Lease{a, g}, time.Minute)

	require.NoError(t, err)
	assert.WithinDuration(t, dbNow.Add(time.Minute), *readLease(t, db, acmeWorker).ValidUntil, time.Second)
	taken := readLease(t, db, globex)
	assert.Equal(t, "ec-2", *taken.HeldBy)
	assert.WithinDuration(t, dbNow.Add(time.Second), *taken.ValidUntil, 2*time.Second, "the newer holder's lease is not moved")

	dbNow2, _, err := repo.Renew(ctx, "ec-1", nil, time.Minute)
	require.NoError(t, err, "renewing nothing still reads the database's clock")
	assert.False(t, dbNow2.Before(dbNow))
}

// The time Take and Renew return is the database's as it answers, not as it
// started: the worker measures its clock against it, and a wait for a lock on
// the worker's row, here 200 ms, would count as a difference between the two.
func TestWorkerConnections_TheDatabasesTimeIsReadAfterAWaitForTheWorkersRow(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	repo := postgres.NewWorkerConnectionRepository(db)
	taking := workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}
	held, _, err := repo.Take(ctx, taking, time.Minute)
	require.NoError(t, err)
	type answer struct {
		at  time.Time
		err error
	}
	for _, statement := range []struct {
		name string
		run  func() answer
	}{
		{"Renew", func() answer {
			at, _, err := repo.Renew(ctx, "ec-1", []workerconn.Lease{held}, time.Minute)
			return answer{at, err}
		}},
		{"Take", func() answer {
			_, at, err := repo.Take(ctx, taking, time.Minute)
			return answer{at, err}
		}},
	} {
		t.Run(statement.name, func(t *testing.T) {
			lock, err := db.BeginTxx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = lock.Rollback() }()
			_, err = lock.ExecContext(ctx, `SELECT 1 FROM worker_connections FOR UPDATE`)
			require.NoError(t, err)
			answered := make(chan answer, 1)
			go func() { answered <- statement.run() }()

			time.Sleep(200 * time.Millisecond)
			var released time.Time
			require.NoError(t, db.GetContext(ctx, &released, `SELECT now()`))
			require.NoError(t, lock.Rollback())

			got := <-answered
			require.NoError(t, got.err)
			assert.False(t, got.at.Before(released), "answered at %s, though the row was free only at %s", got.at, released)
		})
	}
}

// A closed connection clears its lease and records when it closed, unless a
// newer connection already took the lease.
func TestWorkerConnections_ReleaseClearsTheLeaseOfItsOwnEpochOnly(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	first, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)

	require.NoError(t, repo.Release(ctx, "ec-1", first, workerconn.DisconnectWorkerClosed))

	row := readLease(t, db, acmeWorker)
	assert.Nil(t, row.HeldBy)
	assert.Nil(t, row.ValidUntil)
	assert.NotNil(t, row.DisconnectedSince)
	assert.Equal(t, int64(1), row.Epoch, "the epoch stays")

	second, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	assert.Nil(t, readLease(t, db, acmeWorker).DisconnectedSince, "a new connection clears disconnected_since")
	require.NoError(t, repo.Release(ctx, "ec-1", first, workerconn.DisconnectWorkerClosed), "releasing a superseded lease is no error")
	row = readLease(t, db, acmeWorker)
	require.NotNil(t, row.HeldBy)
	assert.Equal(t, "ec-2", *row.HeldBy)
	assert.EqualValues(t, second.Epoch, row.Epoch)
}

func removeWorker(t *testing.T, db *sqlx.DB, id workerconn.Identity) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO worker_removals (tenant_id, worker_id) VALUES ($1, $2)`, id.TenantID, id.WorkerID)
	require.NoError(t, err)
}

// A removed worker's connection takes no lease: Take is ErrWorkerRemoved and
// leaves the worker's row as it was.
func TestWorkerConnections_TakeRefusesARemovedWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	first, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, repo.Release(ctx, "ec-1", first, workerconn.DisconnectWorkerClosed))
	removeWorker(t, db, acmeWorker)

	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)

	assert.ErrorIs(t, err, workerconn.ErrWorkerRemoved)
	row := readLease(t, db, acmeWorker)
	assert.Nil(t, row.HeldBy)
	assert.Equal(t, int64(1), row.Epoch)

	removed, err := repo.Removed(ctx, acmeWorker)
	require.NoError(t, err)
	assert.True(t, removed)
	removed, err = repo.Removed(ctx, workerconn.Identity{TenantID: "acme", WorkerID: "other"})
	require.NoError(t, err)
	assert.False(t, removed)
}

// Renew reports every lease it did not renew and why: a newer connection
// took it, or the worker was removed, whose lease is not renewed even while
// this instance still holds it.
func TestWorkerConnections_RenewReportsTheLeasesItLost(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	globex := workerconn.Identity{TenantID: "globex", WorkerID: "worker"}
	initech := workerconn.Identity{TenantID: "initech", WorkerID: "worker"}
	a, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Second)
	require.NoError(t, err)
	g, _, err := repo.Take(ctx, workerconn.Taking{Identity: globex, Instance: "ec-1"}, time.Second)
	require.NoError(t, err)
	i, _, err := repo.Take(ctx, workerconn.Taking{Identity: initech, Instance: "ec-1"}, time.Second)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: globex, Instance: "ec-2"}, time.Second)
	require.NoError(t, err)
	removeWorker(t, db, initech)

	dbNow, lost, err := repo.Renew(ctx, "ec-1", []workerconn.Lease{a, g, i}, time.Minute)

	require.NoError(t, err)
	assert.ElementsMatch(t, []workerconn.LostLease{
		{Lease: g, Loss: workerconn.LossTaken},
		{Lease: i, Loss: workerconn.LossRemoved},
	}, lost)
	assert.WithinDuration(t, dbNow.Add(time.Minute), *readLease(t, db, acmeWorker).ValidUntil, time.Second)
	assert.WithinDuration(t, dbNow.Add(time.Second), *readLease(t, db, initech).ValidUntil, 2*time.Second,
		"a removed worker's lease is not renewed")

	_, lost, err = repo.Renew(ctx, "ec-1", nil, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, lost)
}

// The instance that held an older connection counts a takeover on the
// worker's row and reads who holds the lease now.
func TestWorkerConnections_CountTakeoverReturnsTheNewHolder(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	_, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1", FromAddress: "10.0.0.7:1"}, time.Minute)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2", FromAddress: "203.0.113.9:2"}, time.Minute)
	require.NoError(t, err)

	holder, err := repo.CountTakeover(ctx, acmeWorker)

	require.NoError(t, err)
	assert.Equal(t, workerconn.Holder{Instance: "ec-2", FromAddress: "203.0.113.9:2", Epoch: 2}, holder)
	_, err = repo.CountTakeover(ctx, acmeWorker)
	require.NoError(t, err)
	var takeovers int64
	require.NoError(t, db.Get(&takeovers, `SELECT takeovers FROM worker_connections WHERE tenant_id = 'acme' AND worker_id = 'worker'`))
	assert.Equal(t, int64(2), takeovers)
}

// A connection that takes the lease records the worker's version and clock
// offset from Hello and when the lease was taken; a renewal moves that time
// on, and a release keeps it, so the lease's age keeps growing while the
// worker has no connection.
func TestWorkerConnections_TakeRecordsVersionClockAndRenewal(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)

	lease, dbNow, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1", Version: "0.27.0",
		CheckReport: workerconn.CheckReport{ClockOffset: workerconn.ClockOffset{Seconds: 2.5, Known: true}}}, time.Minute)
	require.NoError(t, err)

	statuses, readAt, err := repo.Statuses(ctx)
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	s := statuses[0]
	assert.Equal(t, acmeWorker, s.Identity)
	assert.True(t, s.Connected)
	assert.Equal(t, "ec-1", s.Instance)
	assert.Equal(t, "0.27.0", s.Version)
	assert.Equal(t, workerconn.ClockOffset{Seconds: 2.5, Known: true}, s.ClockOffset)
	assert.WithinDuration(t, dbNow, s.RenewedAt, time.Second)
	assert.False(t, readAt.Before(dbNow))

	_, err = db.Exec(`UPDATE worker_connections SET renewed_at = renewed_at - interval '30 seconds'`)
	require.NoError(t, err)
	renewedNow, _, err := repo.Renew(ctx, "ec-1", []workerconn.Lease{lease}, time.Minute)
	require.NoError(t, err)
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.WithinDuration(t, renewedNow, statuses[0].RenewedAt, time.Second, "a renewal moves renewed_at on")

	require.NoError(t, repo.Release(ctx, "ec-1", lease, workerconn.DisconnectWorkerClosed))
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.False(t, statuses[0].Connected)
	assert.Empty(t, statuses[0].Instance)
	assert.WithinDuration(t, renewedNow, statuses[0].RenewedAt, time.Second, "a release keeps renewed_at")
	assert.False(t, statuses[0].DisconnectedSince.IsZero())

	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.Equal(t, workerconn.ClockOffset{}, statuses[0].ClockOffset, "a Hello with no offset clears the old one")
	assert.Empty(t, statuses[0].Version, "a build that is no release names no version")
}

// A lease whose holder stopped renewing it is no working connection, though
// it names a holder.
func TestWorkerConnections_StatusesShowAnExpiredLeaseAsDisconnected(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	_, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	_, err = db.Exec(`UPDATE worker_connections SET valid_until = now() - interval '1 second'`)
	require.NoError(t, err)

	statuses, _, err := repo.Statuses(ctx)

	require.NoError(t, err)
	require.Len(t, statuses, 1)
	assert.False(t, statuses[0].Connected)
	assert.Equal(t, "ec-1", statuses[0].Instance)
	assert.True(t, statuses[0].DisconnectedSince.IsZero())
}

// A release counts one disconnect for its reason, whether or not a newer
// connection took the lease since, and releases the lease only when the
// instance still holds it at its epoch; a release with no reason (a takeover's
// older connection) counts none.
func TestWorkerConnections_ReleaseCountsEveryEndedConnectionOnce(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	first, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, repo.Release(ctx, "ec-1", first, workerconn.DisconnectMissedHeartbeats))
	second, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, repo.Release(ctx, "ec-1", second, workerconn.DisconnectMissedHeartbeats))
	third, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, repo.Release(ctx, "ec-2", third, workerconn.DisconnectReplaced), "a superseded lease is no error")
	require.NoError(t, repo.Release(ctx, "ec-2", third, workerconn.NoDisconnect), "a takeover's older connection counts nothing")

	statuses, _, err := repo.Statuses(ctx)

	require.NoError(t, err)
	assert.Equal(t, map[workerconn.DisconnectReason]uint64{workerconn.DisconnectMissedHeartbeats: 2,
		workerconn.DisconnectReplaced: 1}, statuses[0].Disconnects)
	assert.True(t, statuses[0].Connected, "the superseded release left the newer connection's lease held")
}

// A removed worker is not listed: it is cut off on purpose, so it is no
// worker that went offline.
func TestWorkerConnections_StatusesLeaveOutARemovedWorker(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	globex := workerconn.Identity{TenantID: "globex", WorkerID: "worker"}
	for _, id := range []workerconn.Identity{acmeWorker, globex} {
		_, _, err := repo.Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-1"}, time.Minute)
		require.NoError(t, err)
	}
	removeWorker(t, db, acmeWorker)

	statuses, _, err := repo.Statuses(ctx)

	require.NoError(t, err)
	require.Len(t, statuses, 1)
	assert.Equal(t, globex, statuses[0].Identity)
}

// A connection that takes the lease of a worker with no working connection
// records how long it was offline: since its last connection closed, or since
// a lease nobody renewed ran out. Taking a lease another connection still
// holds, and a worker's first connection, records nothing.
func TestWorkerConnections_TakeRecordsTheOfflineSpellThatEnds(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	first, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	statuses, _, err := repo.Statuses(ctx)
	require.NoError(t, err)
	assert.Empty(t, statuses[0].OfflineSpells, "neither a first connection nor a takeover of a live lease is a spell")
	_ = first

	// Closed 100 seconds ago: a spell in the 120-second bucket.
	_, err = db.Exec(`UPDATE worker_connections SET held_by_instance = NULL, valid_until = NULL,
		disconnected_since = now() - interval '100 seconds'`)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)
	// The holder stopped renewing; the lease ran out 3 seconds ago: a spell in
	// the 5-second bucket.
	_, err = db.Exec(`UPDATE worker_connections SET valid_until = now() - interval '3 seconds'`)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
	require.NoError(t, err)
	// Offline for two days: past every bound.
	_, err = db.Exec(`UPDATE worker_connections SET held_by_instance = NULL, valid_until = NULL,
		disconnected_since = now() - interval '2 days'`)
	require.NoError(t, err)
	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)

	statuses, _, err = repo.Statuses(ctx)

	require.NoError(t, err)
	h := workerconn.OfflineHistogram(statuses[0].OfflineSpells, workerconn.OfflineSpellBounds)
	assert.Equal(t, uint64(3), h.Count)
	assert.InDelta(t, 100+3+2*86400, h.Sum, 2)
	assert.Equal(t, uint64(0), h.Cumulative[1])
	assert.Equal(t, uint64(1), h.Cumulative[5])
	assert.Equal(t, uint64(1), h.Cumulative[60])
	assert.Equal(t, uint64(2), h.Cumulative[120])
	assert.Equal(t, uint64(2), h.Cumulative[86400])
}

// A check report from the connection that holds the lease updates the
// worker's readiness and clock offset; one from a connection a newer one
// replaced changes nothing.
func TestWorkerConnections_ReportUpdatesTheHeldLeaseOnly(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	first, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1", CheckReport: workerconn.CheckReport{Ready: true}}, time.Minute)
	require.NoError(t, err)

	require.NoError(t, repo.Report(ctx, "ec-1", first, workerconn.CheckReport{
		Ready: false, FailedCheck: "warehouse", ClockOffset: workerconn.ClockOffset{Seconds: -12.25, Known: true}}))

	statuses, _, err := repo.Statuses(ctx)
	require.NoError(t, err)
	assert.False(t, statuses[0].Ready)
	assert.Equal(t, "warehouse", statuses[0].FailedCheck)
	assert.Equal(t, workerconn.ClockOffset{Seconds: -12.25, Known: true}, statuses[0].ClockOffset)

	_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2", CheckReport: workerconn.CheckReport{Ready: true}}, time.Minute)
	require.NoError(t, err)
	require.NoError(t, repo.Report(ctx, "ec-1", first, workerconn.CheckReport{
		ClockOffset: workerconn.ClockOffset{Seconds: 99, Known: true}}))
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.True(t, statuses[0].Ready)
	assert.Equal(t, workerconn.ClockOffset{}, statuses[0].ClockOffset)
}

// Statuses lists every worker, ordered by tenant and worker, with its
// takeovers.
func TestWorkerConnections_StatusesListEveryWorkerInOrder(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	for _, id := range []workerconn.Identity{{TenantID: "globex", WorkerID: "b"}, acmeWorker, {TenantID: "globex", WorkerID: "a"}} {
		_, _, err := repo.Take(ctx, workerconn.Taking{Identity: id, Instance: "ec-1", FromAddress: "10.0.0.1:1"}, time.Minute)
		require.NoError(t, err)
	}
	_, err := repo.CountTakeover(ctx, acmeWorker)
	require.NoError(t, err)

	statuses, _, err := repo.Statuses(ctx)

	require.NoError(t, err)
	require.Len(t, statuses, 3)
	assert.Equal(t, acmeWorker, statuses[0].Identity)
	assert.Equal(t, uint64(1), statuses[0].Takeovers)
	assert.Equal(t, "10.0.0.1:1", statuses[0].FromAddress)
	assert.Equal(t, workerconn.Identity{TenantID: "globex", WorkerID: "a"}, statuses[1].Identity)
	assert.Equal(t, workerconn.Identity{TenantID: "globex", WorkerID: "b"}, statuses[2].Identity)
	assert.Equal(t, uint64(0), statuses[1].Takeovers)
	assert.False(t, statuses[0].ConnectedSince.IsZero())
}

// Two connections of an offline worker that take its lease at once end one
// offline spell, not two: the second waits for the first's lock and then
// finds the lease held.
func TestWorkerConnections_TwoTakesAtOnceRecordOneSpell(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	for round := range 20 {
		_, err := db.Exec(`TRUNCATE worker_offline_spells`)
		require.NoError(t, err)
		_, _, err = repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
		require.NoError(t, err)
		_, err = db.Exec(`UPDATE worker_connections SET held_by_instance = NULL, valid_until = NULL,
			disconnected_since = now() - interval '10 seconds'`)
		require.NoError(t, err)

		start := make(chan struct{})
		errs := make(chan error, 2)
		for _, instance := range []string{"ec-1", "ec-2"} {
			go func() {
				<-start
				_, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: instance}, time.Minute)
				errs <- err
			}()
		}
		close(start)
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)

		statuses, _, err := repo.Statuses(ctx)
		require.NoError(t, err)
		h := workerconn.OfflineHistogram(statuses[0].OfflineSpells, workerconn.OfflineSpellBounds)
		require.Equal(t, uint64(1), h.Count, "round %d", round)
	}
}

// A connection that takes the lease while the release of the old one has not
// committed waits for it, then sees the lease released and records the
// offline spell that ends.
func TestWorkerConnections_TakeDuringAReleaseRecordsTheSpell(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	old, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1"}, time.Minute)
	require.NoError(t, err)

	tx, err := db.BeginTxx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.Exec(`UPDATE worker_connections SET held_by_instance = NULL, valid_until = NULL,
		disconnected_since = now() WHERE tenant_id = $1 AND worker_id = $2 AND epoch = $3`,
		acmeWorker.TenantID, acmeWorker.WorkerID, old.Epoch)
	require.NoError(t, err)

	taken := make(chan error, 1)
	go func() {
		_, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-2"}, time.Minute)
		taken <- err
	}()
	// Take blocks on the release's row lock until the release commits.
	require.Never(t, func() bool { return len(taken) > 0 }, 300*time.Millisecond, 20*time.Millisecond)
	require.NoError(t, tx.Commit())
	require.NoError(t, <-taken)

	statuses, _, err := repo.Statuses(ctx)
	require.NoError(t, err)
	h := workerconn.OfflineHistogram(statuses[0].OfflineSpells, workerconn.OfflineSpellBounds)
	assert.Equal(t, uint64(1), h.Count, "the spell that ended when ec-2 took the lease")
}

// A connection that takes the lease records the Job capacity the worker
// offered in Hello, and a later take replaces it: a Hello that names none
// records none, and one beyond the column's integer records its largest value.
func TestWorkerConnections_TakeRecordsTheJobCapacityTheWorkerOffers(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	offered := func() *int64 {
		var c *int64
		require.NoError(t, db.Get(&c, `SELECT job_capacity FROM worker_connections WHERE tenant_id = $1 AND worker_id = $2`,
			acmeWorker.TenantID, acmeWorker.WorkerID))
		return c
	}

	for _, c := range []struct {
		hello uint32
		want  *int64
	}{{8, new(int64(8))}, {3, new(int64(3))}, {0, nil}, {4_000_000_000, new(int64(math.MaxInt32))}} {
		_, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1", JobCapacity: c.hello}, 45*time.Second)
		require.NoError(t, err)
		assert.Equal(t, c.want, offered(), "a Hello offering %d", c.hello)
	}
}

// The check results of a Hello are stored when its connection takes the
// lease, each check's with its time, a check not run with none and a check
// that is off as off, and a report replaces them; Statuses reads them back in
// order.
func TestWorkerConnections_TakeAndReportStoreTheCheckResults(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	repo := postgres.NewWorkerConnectionRepository(db)
	at := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	first := []workerconn.CheckResult{
		{Check: pkgmodel.WorkerCheckKubernetesPermissions, Passed: true, CheckedAt: at},
		{Check: pkgmodel.WorkerCheckWarehouse, Problem: "not checked yet", Running: true},
		{Check: pkgmodel.WorkerCheckNetworkPolicy, Off: true, Problem: "switched off: no Job network policy"},
	}
	lease, _, err := repo.Take(ctx, workerconn.Taking{Identity: acmeWorker, Instance: "ec-1",
		CheckReport: workerconn.CheckReport{FailedCheck: "warehouse", Checks: first}}, 45*time.Second)
	require.NoError(t, err)
	statuses, _, err := repo.Statuses(ctx)
	require.NoError(t, err)
	require.Len(t, statuses, 1)
	assert.Equal(t, first, statuses[0].Checks)

	then := []workerconn.CheckResult{{Check: pkgmodel.WorkerCheckWarehouse, Passed: true, CheckedAt: at.Add(time.Minute)}}
	require.NoError(t, repo.Report(ctx, "ec-1", lease, workerconn.CheckReport{Ready: true, Checks: then}))
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.Equal(t, then, statuses[0].Checks)
	assert.True(t, statuses[0].Ready)

	require.NoError(t, repo.Report(ctx, "ec-1", lease, workerconn.CheckReport{Ready: true}))
	statuses, _, err = repo.Statuses(ctx)
	require.NoError(t, err)
	assert.Empty(t, statuses[0].Checks, "a report of no check stores none")
}
