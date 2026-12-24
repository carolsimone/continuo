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

// setupPostgres opens run-controller's test database with every table empty, for
// a test that counts rows, passes over every tenant or stores fixed names.
func setupPostgres(t *testing.T) *sqlx.DB {
	t.Helper()
	db := OpenPostgres(t)
	require.NoError(t, emptyTables(context.Background(), db))
	return db
}

// emptyTables deletes every row of run-controller's tables. It refuses a
// database that another login uses: a running run-controller would change the
// tests' rows, and the tests would delete the runs of its installation. A
// session that is closing gets a second to go.
func emptyTables(ctx context.Context, db *sqlx.DB) error {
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
	var tables []string
	if err := db.SelectContext(ctx, &tables, `
		SELECT quote_ident(tablename) FROM pg_tables
		WHERE schemaname = 'public' AND tablename <> 'flyway_schema_history'`); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `TRUNCATE `+strings.Join(tables, ", "))
	return err
}

// A database that a run-controller is connected to under its own login keeps its
// rows: the tests are refused with the login's name rather than delete them.
func TestEmptyTables_RefusesADatabaseARunControllerUses(t *testing.T) {
	db := setupPostgres(t)
	runID := uuid.New()
	_, err := db.Exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at) VALUES ('acme', $1, 'daily', 'running', now())`, runID)
	require.NoError(t, err)
	OpenPostgresAsRunController(t)

	err = emptyTables(context.Background(), db)

	require.ErrorContains(t, err, "continuo_run_controller uses the test database")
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
