//go:build integration && linux

package db_test

import (
	"context"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/db/dbtest"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noticedWithin is how soon a dead connection must be noticed: before
// execution-controller renews its workers' leases the next time.
const noticedWithin = workerprotocol.HeartbeatInterval

// openThroughProxy opens a pool of at most open connections, which it keeps when
// they are idle, through a proxy whose network the test can end.
func openThroughProxy(t *testing.T, open int) (*dbtest.Proxy, *sqlx.DB) {
	t.Helper()
	proxy, cfg := dbtest.NewProxy(t, testPostgres(t))
	db, err := pkgdb.Open(context.Background(), cfg, pkgconfig.PoolConfig{MaxOpenConns: open, MaxIdleConns: open})
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return proxy, db
}

// openDirectly opens a pool with no proxy between it and Postgres.
func openDirectly(t *testing.T) *sqlx.DB {
	t.Helper()
	db, err := pkgdb.Open(context.Background(), testPostgres(t), startupTestPool)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func selectOne(db *sqlx.DB) func() error {
	return func() error {
		var one int
		return db.Get(&one, `SELECT 1`)
	}
}

func TestAStatementOnADeadConnectionFailsAndTheNextOneSucceeds(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	proxy.CutConnections()

	require.Error(t, dbtest.Start(selectOne(db)).Result(t, noticedWithin))

	require.NoError(t, dbtest.Start(selectOne(db)).Result(t, time.Second), "the next statement has a new connection")
}

// Postgres acknowledged the statement, so nothing the client sent is
// unacknowledged when the network ends: only a probe finds out.
func TestAConnectionThatDiesWhilePostgresRunsTheStatementFailsIt(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	var backend int
	require.NoError(t, db.Get(&backend, `SELECT pg_backend_pid()`))
	statement := dbtest.Start(func() error {
		_, err := db.Exec(`SELECT pg_sleep(60)`)
		return err
	})
	direct := openDirectly(t)
	require.Eventually(t, func() bool {
		var running bool
		err := direct.Get(&running, `SELECT state = 'active' AND query LIKE '%pg_sleep%' FROM pg_stat_activity WHERE pid = $1`, backend)
		return err == nil && running
	}, 5*time.Second, 5*time.Millisecond, "Postgres runs the statement")
	proxy.CutConnections()

	require.Error(t, statement.Result(t, noticedWithin))

	require.NoError(t, dbtest.Start(selectOne(db)).Result(t, time.Second), "the next statement has a new connection")
}

func TestOpeningAConnectionToASideThatNeverAnswersFails(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	db.SetMaxIdleConns(0) // closes the connection Open made
	proxy.DropNewConnections()

	require.Error(t, dbtest.Start(selectOne(db)).Result(t, noticedWithin))

	proxy.TakeNewConnections()
	require.NoError(t, dbtest.Start(selectOne(db)).Result(t, time.Second), "the next statement opens a connection")
}

// The connections died while no statement used them, longer ago than the limit,
// so the pool finds them dead before it sends a statement on one.
func TestAStatementAfterIdleConnectionsDiedSucceedsAtOnce(t *testing.T) {
	t.Parallel()
	const idle = 5
	proxy, db := openThroughProxy(t, idle)
	var held []*sqlx.Conn
	for range idle {
		c, err := db.Connx(context.Background())
		require.NoError(t, err)
		held = append(held, c)
	}
	for _, c := range held {
		require.NoError(t, c.Close(), "the connection goes back to the pool")
	}
	require.Equal(t, idle, db.Stats().Idle)
	proxy.CutConnections()
	time.Sleep(pkgdb.DeadConnectionLimit + 2*time.Second)

	require.NoError(t, dbtest.Start(selectOne(db)).Result(t, time.Second))
}

func TestAHealthyStatementMayRunLongerThanTheLimit(t *testing.T) {
	t.Parallel()
	_, db := openThroughProxy(t, 1)

	statement := dbtest.Start(func() error {
		_, err := db.Exec(`SELECT pg_sleep($1)`, (pkgdb.DeadConnectionLimit + 3*time.Second).Seconds())
		return err
	})

	require.NoError(t, statement.Result(t, 2*pkgdb.DeadConnectionLimit))
}

// The network ends under a transaction that holds the lock of a row. Postgres
// must notice too: until it ends the transaction, whoever wants the row waits. The
// test does not roll it back, since that would wait on the dead connection: the
// proxy closes the connection when the test ends.
func TestTheRowLockOfADeadTransactionIsFreed(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	const lockARow = `SELECT version FROM flyway_schema_history WHERE installed_rank = (SELECT min(installed_rank) FROM flyway_schema_history) FOR UPDATE`
	dead, err := db.Beginx()
	require.NoError(t, err)
	_, err = dead.Exec(lockARow)
	require.NoError(t, err)
	direct := openDirectly(t)
	_, err = direct.Exec(lockARow + ` NOWAIT`)
	require.ErrorContains(t, err, "could not obtain lock", "the transaction holds the row")
	proxy.CutConnections()

	other := dbtest.Start(func() error {
		_, err := direct.Exec(lockARow)
		return err
	})

	assert.NoError(t, other.Result(t, noticedWithin))
}
