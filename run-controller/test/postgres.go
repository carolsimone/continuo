// Package test opens the database run-controller's tests run on, and holds the
// tests that drive several of its packages together on it.
package test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgdb "github.com/carolsimone/continuo/pkg/db"
	"github.com/carolsimone/continuo/pkg/testdeps"
	"github.com/jmoiron/sqlx"
)

const (
	// databaseLock is the key of the Postgres advisory lock a test binary holds
	// while it uses run-controller's test database.
	databaseLock = 861248013
	// maxWaitForDatabase is how long a test binary waits for the others to end:
	// all of run-controller's together use the database for under a minute.
	maxWaitForDatabase = 2 * time.Minute
)

var (
	errNoPostgres = errors.New("POSTGRES_HOST is not set; run `make test-go COMPONENT=run-controller`")
	errNoTables   = errors.New("run-controller's tables are missing; `make test-deps-up` applies the Flyway migrations")
)

// OpenPostgres opens run-controller's test database for tb and closes it when
// tb ends. The database is the one of docker-compose.yml that the POSTGRES_*
// settings name, on the schema the Flyway migrations built: make test-go starts
// it and sets them. With POSTGRES_HOST unset, or no database behind it, tb is
// skipped, or fails when REQUIRE_TEST_DEPS is set (pkg/testdeps).
//
// go test runs several packages at once, and run-controller's share this one
// database. So the first call takes the database for the whole test binary,
// until the binary ends: the tests of one package at a time run on it.
func OpenPostgres(tb testing.TB) *sqlx.DB {
	tb.Helper()
	db, err := openPostgres(context.Background())
	if errors.Is(err, errNoTables) {
		tb.Fatal(err)
	}
	if err != nil {
		testdeps.Unavailable(tb, "run-controller's test database: %v", err)
	}
	tb.Cleanup(func() { _ = db.Close() })
	return db
}

// OpenPostgresAsRunController is OpenPostgres with the component's own login,
// which owns no table, as every deployment runs it. The password is the local
// one db/init-databases.sh gives it, or RUN_CONTROLLER_LOGIN_TEST_PASSWORD.
func OpenPostgresAsRunController(tb testing.TB) *sqlx.DB {
	tb.Helper()
	password := os.Getenv("RUN_CONTROLLER_LOGIN_TEST_PASSWORD")
	if password == "" {
		password = "local-" + "continuo_run_controller"
	}
	tb.Setenv("POSTGRES_USER", "continuo_run_controller")
	tb.Setenv("POSTGRES_PASSWORD", password)
	return OpenPostgres(tb)
}

func openPostgres(ctx context.Context) (*sqlx.DB, error) {
	cfg := pkgconfig.LoadPostgres(&pkgconfig.Validator{})
	if cfg.Host == "" {
		return nil, errNoPostgres
	}
	taken.once.Do(func() { taken.session, taken.err = takeDatabase(ctx, cfg) })
	if taken.err != nil {
		return nil, taken.err
	}
	return pkgdb.Open(ctx, cfg, pkgconfig.PoolConfig{MaxOpenConns: 10, MaxIdleConns: 2})
}

// taken is the session that keeps the database for this test binary. Nothing
// closes it: it ends, and frees the database, with the binary, however that
// ends.
var taken struct {
	once    sync.Once
	session *sqlx.Conn
	err     error
}

// takeDatabase waits until no other test binary uses the database cfg names and
// returns the session that keeps it for this one. It asks for the lock again
// and again rather than wait for it inside Postgres, where the wait would count
// among the lock waits some tests look for.
func takeDatabase(ctx context.Context, cfg pkgconfig.PostgresConfig) (*sqlx.Conn, error) {
	db, err := pkgdb.Open(ctx, cfg, pkgconfig.PoolConfig{MaxOpenConns: 1, MaxIdleConns: 1})
	if err != nil {
		return nil, err
	}
	session, err := db.Connx(ctx)
	if err != nil {
		return nil, err
	}
	for deadline := time.Now().Add(maxWaitForDatabase); ; time.Sleep(50 * time.Millisecond) {
		var ours bool
		if err := session.GetContext(ctx, &ours, `SELECT pg_try_advisory_lock($1)`, databaseLock); err != nil {
			return nil, err
		}
		if ours {
			break
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("another test binary has used it for %s", maxWaitForDatabase)
		}
	}
	var migrated bool
	if err := session.GetContext(ctx, &migrated, `SELECT to_regclass('runs') IS NOT NULL`); err != nil {
		return nil, err
	}
	if !migrated {
		return nil, errNoTables
	}
	return session, nil
}
