package test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupPostgres opens run-controller's test database with every table empty and
// t's own, for a test that counts rows, passes over every tenant or stores fixed
// names.
func setupPostgres(t *testing.T) *sqlx.DB {
	t.Helper()
	db := OpenPostgres(t)
	ownTables(t, db)
	return db
}

// ownTables makes run-controller's tables t's own: they are empty when t begins,
// so t wrote every row they hold when it ends, and it deletes those.
func ownTables(t *testing.T, db *sqlx.DB) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, checkUnused(ctx, db))
	tables, err := tableNames(ctx, db)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		_, err := db.ExecContext(ctx, `TRUNCATE `+strings.Join(tables, ", "))
		assert.NoError(t, err, "delete the rows the test wrote")
	})
}

// checkUnused returns an error that says who uses the database, or nil. A
// database that holds a row is in use: an installation wrote it, or a test run
// that was killed before it deleted its own. So is one that another login is
// connected to: a running run-controller would change the tests' rows, and the
// tests would delete the rows it writes. A session that is closing gets a second
// to go.
func checkUnused(ctx context.Context, db *sqlx.DB) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for wait := time.Second; ; wait -= 50 * time.Millisecond {
		var others []string
		if err := db.SelectContext(ctx, &others, `
			SELECT DISTINCT usename FROM pg_stat_activity
			WHERE datname = current_database() AND usename <> current_user ORDER BY usename`); err != nil {
			return err
		}
		if len(others) == 0 {
			break
		}
		if wait <= 0 {
			return fmt.Errorf("%s uses the test database: stop it, or run the tests in a worktree, where make test-go starts databases of their own",
				strings.Join(others, ", "))
		}
		time.Sleep(50 * time.Millisecond)
	}
	tables, err := tableNames(ctx, db)
	if err != nil {
		return err
	}
	var used []string
	for _, table := range tables {
		var holdsRows bool
		if err := db.GetContext(ctx, &holdsRows, `SELECT EXISTS (SELECT 1 FROM `+table+`)`); err != nil {
			return err
		}
		if holdsRows {
			used = append(used, table)
		}
	}
	if len(used) > 0 {
		return fmt.Errorf("the test database holds rows these tests did not write, in %s: "+
			"run them in a worktree, where make test-go starts databases of their own, "+
			"or, when nobody needs the data of this checkout's databases, delete them with make test-deps-down",
			strings.Join(used, ", "))
	}
	return nil
}

// tableNames lists run-controller's tables, quoted for SQL.
func tableNames(ctx context.Context, db *sqlx.DB) ([]string, error) {
	var tables []string
	err := db.SelectContext(ctx, &tables, `
		SELECT quote_ident(tablename) FROM pg_tables
		WHERE schemaname = 'public' AND tablename <> 'flyway_schema_history' ORDER BY tablename`)
	return tables, err
}

// The tests do not run beside a run-controller that is connected to the database
// under its own login: they are refused with the login's name.
func TestCheckUnused_RefusesADatabaseARunControllerUses(t *testing.T) {
	db := setupPostgres(t)
	OpenPostgresAsRunController(t)

	require.ErrorContains(t, checkUnused(context.Background(), db), "continuo_run_controller uses the test database")
}

// A database that holds rows keeps them: they can be an installation's, so the
// tests are refused with the names of the tables that hold them.
func TestCheckUnused_RefusesADatabaseThatHoldsRows(t *testing.T) {
	db := setupPostgres(t)
	runID := uuid.New()
	_, err := db.Exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at) VALUES ('acme', $1, 'daily', 'running', now())`, runID)
	require.NoError(t, err)

	require.ErrorContains(t, checkUnused(context.Background(), db), "rows these tests did not write, in runs:")
	assert.Equal(t, 1, countOf(t, db, `SELECT count(*) FROM runs WHERE run_id = $1`, runID))
}

// The database belongs to this test binary while it runs: another session, as
// the tests of another package open one, does not get it.
func TestOpenPostgres_KeepsTheDatabaseForThisTestBinary(t *testing.T) {
	db := OpenPostgres(t)

	var free bool
	require.NoError(t, db.Get(&free, `SELECT pg_try_advisory_lock($1)`, databaseLock))

	assert.False(t, free)
}
