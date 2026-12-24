//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
)

// plantedAttempts is the task collection the contract suite drives, bound to a
// transaction that is rolled back when the test ends, with a way to plant a
// task in that transaction.
type plantedAttempts struct {
	run.TaskCollection
	tx       *sqlx.Tx
	tenantID string
}

func (p plantedAttempts) PlantTask(t *testing.T) uuid.UUID {
	t.Helper()
	runID, taskID := uuid.New(), uuid.New()
	_, err := p.tx.Exec(`
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at)
		VALUES ($1, $2, $3, 'running', $4)`, p.tenantID, runID, "attempts-"+runID.String()[:8], time.Now())
	require.NoError(t, err)
	_, err = p.tx.Exec(`
		INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries)
		VALUES ($1, $2, $3, 'svc', 'sch', 'tbl', 'job', 'pending', 2)`, p.tenantID, taskID, runID)
	require.NoError(t, err)
	return taskID
}

// The Postgres task collection holds the behaviour every store of attempts
// shares. Each test plants, writes and reads in one transaction that is rolled
// back, so its rows are seen by no other session.
func TestTaskCollection_HoldsTheAttemptContract(t *testing.T) {
	db := newTestDB(t)
	repositorytest.RunAttemptContract(t, func(t *testing.T) repositorytest.AttemptStore {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		tenantID := "contract-" + uuid.NewString()
		return plantedAttempts{
			TaskCollection: postgres.NewTaskCollection(db, discardLogger()).ForTenant(tenantID).WithTx(tx),
			tx:             tx, tenantID: tenantID,
		}
	})
}
