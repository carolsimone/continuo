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

// call is a call that runs on a goroutine of its own, since one on a dead
// connection may never return.
type call struct{ err chan error }

func start(do func() error) call {
	c := call{err: make(chan error, 1)}
	go func() { c.err <- do() }()
	return c
}

// result waits for the call and returns its error. It fails the test when the
// call has not returned within limit.
func (c call) result(t *testing.T, limit time.Duration) error {
	t.Helper()
	began := time.Now()
	select {
	case err := <-c.err:
		t.Logf("returned after %s: %v", time.Since(began).Round(time.Millisecond), err)
		return err
	case <-time.After(limit):
		t.Fatalf("still blocked after %s", limit)
		return nil
	}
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

	require.Error(t, start(selectOne(db)).result(t, noticedWithin))

	require.NoError(t, start(selectOne(db)).result(t, time.Second), "the next statement has a new connection")
}

// Postgres acknowledged the statement, so nothing the client sent is
// unacknowledged when the network ends: only a probe finds out.
func TestAConnectionThatDiesWhilePostgresRunsTheStatementFailsIt(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	var backend int
	require.NoError(t, db.Get(&backend, `SELECT pg_backend_pid()`))
	statement := start(func() error {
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

	require.Error(t, statement.result(t, noticedWithin))

	require.NoError(t, start(selectOne(db)).result(t, time.Second), "the next statement has a new connection")
}

func TestOpeningAConnectionToASideThatNeverAnswersFails(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	db.SetMaxIdleConns(0) // closes the connection Open made
	proxy.DropNewConnections()

	require.Error(t, start(selectOne(db)).result(t, noticedWithin))

	proxy.TakeNewConnections()
	require.NoError(t, start(selectOne(db)).result(t, time.Second), "the next statement opens a connection")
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

	require.NoError(t, start(selectOne(db)).result(t, time.Second))
}

func TestAHealthyStatementMayRunLongerThanTheLimit(t *testing.T) {
	t.Parallel()
	_, db := openThroughProxy(t, 1)

	statement := start(func() error {
		_, err := db.Exec(`SELECT pg_sleep($1)`, (pkgdb.DeadConnectionLimit + 3*time.Second).Seconds())
		return err
	})

	require.NoError(t, statement.result(t, 2*pkgdb.DeadConnectionLimit))
}

// The network ends under a transaction that holds the lock of a row. Postgres
// must notice too: until it ends the transaction, whoever wants the row waits.
func TestTheRowLockOfADeadTransactionIsFreed(t *testing.T) {
	t.Parallel()
	proxy, db := openThroughProxy(t, 1)
	const lockARow = `SELECT version FROM flyway_schema_history WHERE installed_rank = (SELECT min(installed_rank) FROM flyway_schema_history) FOR UPDATE`
	dead, err := db.Beginx()
	require.NoError(t, err)
	defer func() { _ = dead.Rollback() }()
	_, err = dead.Exec(lockARow)
	require.NoError(t, err)
	direct := openDirectly(t)
	_, err = direct.Exec(lockARow + ` NOWAIT`)
	require.ErrorContains(t, err, "could not obtain lock", "the transaction holds the row")
	proxy.CutConnections()

	other := start(func() error {
		_, err := direct.Exec(lockARow)
		return err
	})

	assert.NoError(t, other.result(t, noticedWithin))
}
