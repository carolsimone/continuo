//go:build integration

package workerconn_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sessionsOn returns the Sessions of instance ec-1 on the real
// execution-controller Postgres.
func sessionsOn(db *sqlx.DB) *workerconn.Sessions {
	return workerconn.NewSessions(postgres.NewWorkerConnectionRepository(db), postgres.NewDatabaseClock(db), domain.NewJudge("", 1), "ec-1", quiet())
}

// slowCommits makes every commit on db take 20 ms longer, as on a slow disk.
// db keeps one free connection, the one the settings hold for, beside the one
// that holds the suite's lock.
func slowCommits(t *testing.T, db *sqlx.DB) {
	t.Helper()
	db.SetMaxOpenConns(2)
	for _, set := range []string{`SET commit_delay = 20000`, `SET commit_siblings = 0`} {
		_, err := db.Exec(set)
		require.NoError(t, err)
	}
}

// The worker measures its clock against the database's as Sessions holds it,
// so the time a commit takes must not count: with commits 20 ms slower, the
// clock held after a lease was taken, and after it was renewed, is less than
// 5 ms off the database's. The best of five tries counts, since a busy machine
// can hold up any one of them.
func TestNow_ASlowCommitIsNoPartOfTheDatabasesClock(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	slowCommits(t, db)
	ctx := context.Background()
	for name, write := range map[string]func(s *workerconn.Sessions) error{
		"a lease taken": func(s *workerconn.Sessions) error {
			_, _, err := s.Open(ctx, acme, helloOf(acme), "")
			return err
		},
		"a lease renewed": func(s *workerconn.Sessions) error { return s.Renew(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			off := time.Hour
			for range 5 {
				s := sessionsOn(db)
				_, _, err := s.Open(ctx, globex, helloOf(globex), "")
				require.NoError(t, err)
				require.NoError(t, write(s))
				off = min(off, offTheDatabase(t, db, s))
			}
			assert.Less(t, off, 5*time.Millisecond)
		})
	}
}

// A wait for a lock on the worker's row, here 200 ms, is no difference between
// the two clocks either.
func TestNow_AWaitForTheWorkersRowIsNoPartOfTheDatabasesClock(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for name, write := range map[string]func(s *workerconn.Sessions) error{
		"a lease taken": func(s *workerconn.Sessions) error {
			_, _, err := s.Open(ctx, acme, helloOf(acme), "")
			return err
		},
		"a lease renewed": func(s *workerconn.Sessions) error { return s.Renew(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			s := sessionsOn(db)
			_, _, err := s.Open(ctx, acme, helloOf(acme), "")
			require.NoError(t, err)
			lock, err := db.BeginTxx(ctx, nil)
			require.NoError(t, err)
			defer func() { _ = lock.Rollback() }()
			_, err = lock.ExecContext(ctx, `SELECT 1 FROM worker_connections FOR UPDATE`)
			require.NoError(t, err)
			written := make(chan error, 1)
			go func() { written <- write(s) }()

			time.Sleep(200 * time.Millisecond)
			require.Empty(t, written, "the write waits for the row")
			require.NoError(t, lock.Rollback())

			require.NoError(t, <-written)
			assert.Less(t, offTheDatabase(t, db, s), 100*time.Millisecond)
		})
	}
}

// offTheDatabase is how far the clock s holds is off the database's, either
// way: the database's time is read between two readings of the clock s holds,
// and what it is outside them counts.
func offTheDatabase(t *testing.T, db *sqlx.DB, s *workerconn.Sessions) time.Duration {
	t.Helper()
	before := s.Now()
	var dbNow time.Time
	require.NoError(t, db.Get(&dbNow, `SELECT clock_timestamp()`))
	after := s.Now()
	return max(before.Sub(dbNow), dbNow.Sub(after), 0)
}
