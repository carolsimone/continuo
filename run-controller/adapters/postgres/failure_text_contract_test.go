//go:build integration

package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
)

// plantedFailureTexts is the repository the contract suite drives, bound to a
// transaction that is rolled back when the test ends, with a way to plant
// runs and attempts in that transaction and read their text back.
type plantedFailureTexts struct {
	*postgres.FailureTextRepository
	tx *sqlx.Tx
}

func (p plantedFailureTexts) PlantRun(t *testing.T, tenantID string, status run.RunStatus, createdAt time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := p.tx.Exec(`
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at)
		VALUES ($1, $2, $3, $4, $5)`, tenantID, id, "erase-"+id.String()[:8], string(status), createdAt)
	require.NoError(t, err)
	return id
}

func (p plantedFailureTexts) PlantAttempt(t *testing.T, tenantID string, runID uuid.UUID, a repositorytest.PlantedAttempt) {
	t.Helper()
	_, err := p.tx.Exec(`
		INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries)
		VALUES ($1, $2, $3, 'svc', 'sch', 'tbl', 'job', 'failed', 2)
		ON CONFLICT (tenant_id, task_id) DO NOTHING`, tenantID, a.Ref.TaskID, runID)
	require.NoError(t, err)
	_, err = p.tx.Exec(`
		INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, error_message, log_s3_key, run_results_uri, dispatched_at)
		VALUES ($1, $2, $3, 'job', $4, NULLIF($5, ''), NULLIF($6, ''), NULLIF($7, ''), $8)`,
		tenantID, a.Ref.TaskID, a.Ref.Attempt, string(a.Status), a.Text.Message, a.Text.LogKey, a.Text.RunResultsURI, time.Now())
	require.NoError(t, err)
}

func (p plantedFailureTexts) TextOf(t *testing.T, tenantID string, ref failuretext.AttemptRef) (repositorytest.Text, bool) {
	t.Helper()
	var row struct {
		Message sql.NullString `db:"error_message"`
		LogKey  sql.NullString `db:"log_s3_key"`
		Results sql.NullString `db:"run_results_uri"`
	}
	err := p.tx.Get(&row, `
		SELECT error_message, log_s3_key, run_results_uri FROM task_attempts
		WHERE tenant_id = $1 AND task_id = $2 AND attempt = $3`, tenantID, ref.TaskID, ref.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return repositorytest.Text{}, false
	}
	require.NoError(t, err)
	return repositorytest.Text{Message: row.Message.String, LogKey: row.LogKey.String, RunResultsURI: row.Results.String}, true
}

// The Postgres adapter holds the behaviour every FailureTextRepository
// shares. Each test plants, reads and erases in one transaction that is
// rolled back, so its rows are seen by no other session.
func TestFailureTextRepository_HoldsTheFailureTextContract(t *testing.T) {
	db := newTestDB(t)
	repositorytest.RunFailureTextContract(t, func(t *testing.T) repositorytest.FailureTextStore {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return plantedFailureTexts{FailureTextRepository: postgres.NewFailureTextRepository(db, tx), tx: tx}
	})
}

// A write with no transaction open is refused and changes nothing.
func TestFailureTextRepository_RefusesToEraseOutsideATransaction(t *testing.T) {
	db := newTestDB(t)
	repo := postgres.NewFailureTextRepository(db, nil)

	_, err := repo.EraseTenantBatch(context.Background(), "contract-"+uuid.NewString(), 10)
	require.Error(t, err)
	_, err = repo.EraseAttempts(context.Background(), "contract-"+uuid.NewString(), []failuretext.AttemptRef{{TaskID: uuid.New()}})
	require.Error(t, err)
}
