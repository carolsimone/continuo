package postgres_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newSchemaTask inserts one run of the default tenant and one task of it, and
// deletes the run (and through it the task and its attempts) when the test
// ends.
func newSchemaTask(t *testing.T, db *sqlx.DB) uuid.UUID {
	t.Helper()
	return newSchemaTaskOf(t, db, "default")
}

// newSchemaTaskOf inserts one run of tenant and one task of it, and deletes
// the run (and through it the task and its attempts) when the test ends.
func newSchemaTaskOf(t *testing.T, db *sqlx.DB, tenant string) uuid.UUID {
	t.Helper()
	scheduleID, taskID := uuid.New(), uuid.New()
	_, err := db.Exec(`
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at)
		VALUES ($3, $1, $2, 'running', $4)`, scheduleID, "schema-"+scheduleID.String(), tenant, time.Now())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM runs WHERE run_id = $1`, scheduleID)
	})
	_, err = db.Exec(`
		INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries)
		VALUES ((SELECT tenant_id FROM runs WHERE run_id = $2), $1, $2, 'svc', 'sch', 'tbl', 'job-0', 'pending', 2)`, taskID, scheduleID)
	require.NoError(t, err)
	return taskID
}

func insertAttempt(db *sqlx.DB, taskID uuid.UUID, attempt int, status string) error {
	_, err := db.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at)
		VALUES ((SELECT tenant_id FROM tasks WHERE task_id = $1), $1, $2, $3, $4, $5)`, taskID, attempt, "job-name", status, time.Now())
	return err
}

// Deleting a task deletes its attempts.
func TestTaskAttemptsSchema_DeletingATaskDeletesItsAttempts(t *testing.T) {
	db := newTestDB(t)
	taskID := newSchemaTask(t, db)
	require.NoError(t, insertAttempt(db, taskID, 0, "failed"))
	require.NoError(t, insertAttempt(db, taskID, 1, "running"))

	_, err := db.Exec(`DELETE FROM tasks WHERE task_id = $1`, taskID)
	require.NoError(t, err)

	var n int
	require.NoError(t, db.Get(&n, `SELECT count(*) FROM task_attempts WHERE task_id = $1`, taskID))
	assert.Zero(t, n)
}

// An attempt belongs to a stored task of its tenant.
func TestTaskAttemptsSchema_AnAttemptNeedsItsTask(t *testing.T) {
	db := newTestDB(t)

	_, err := db.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at)
		VALUES ('default', $1, 0, 'job-name', 'running', $2)`, uuid.New(), time.Now())

	require.Error(t, err)
	assert.Equal(t, "23503", pqCode(t, err))
}

// Attempt numbers start at 0.
func TestTaskAttemptsSchema_AttemptIsNeverNegative(t *testing.T) {
	db := newTestDB(t)
	taskID := newSchemaTask(t, db)

	err := insertAttempt(db, taskID, -1, "running")

	require.Error(t, err)
	assert.Equal(t, "23514", pqCode(t, err))
}

// An attempt inserted with only its identity and its dispatch time has sent no
// check and is not yet due; the due index covers the three open statuses.
func TestTaskAttemptsSchema_DefaultsAndTheDueIndex(t *testing.T) {
	db := newTestDB(t)
	taskID := newSchemaTask(t, db)
	require.NoError(t, insertAttempt(db, taskID, 0, "dispatched"))

	var row struct {
		ChecksSent  int        `db:"checks_sent"`
		NextCheckAt *time.Time `db:"next_check_at"`
	}
	require.NoError(t, db.Get(&row, `
		SELECT checks_sent, next_check_at FROM task_attempts WHERE task_id = $1 AND attempt = 0`, taskID))
	assert.Zero(t, row.ChecksSent)
	assert.Nil(t, row.NextCheckAt)

	var def string
	require.NoError(t, db.Get(&def, `SELECT indexdef FROM pg_indexes WHERE indexname = 'idx_task_attempts_due'`))
	assert.Contains(t, def, "(next_check_at)")
	for _, status := range []string{"'dispatched'", "'queued'", "'running'"} {
		assert.Contains(t, def, status)
	}
}

// tasks names its current attempt `attempt`, starting at 0; the old
// column name is gone.
func TestTasksSchema_AttemptReplacesRetryCount(t *testing.T) {
	db := newTestDB(t)
	taskID := newSchemaTask(t, db)

	var attempt int
	require.NoError(t, db.Get(&attempt, `SELECT attempt FROM tasks WHERE task_id = $1`, taskID))
	assert.Zero(t, attempt)

	var old int
	require.NoError(t, db.Get(&old, `
		SELECT count(*) FROM information_schema.columns
		WHERE table_name = 'tasks' AND column_name = 'retry_count'`))
	assert.Zero(t, old)
}
