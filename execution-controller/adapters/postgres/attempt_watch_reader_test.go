//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// A watch finds a production attempt by its task and number, and reads
// whether the worker accepted it, its last reported status and whether its
// worker's connection is up or since when it is down.
func TestAttemptWatchReader_ReadsTheAttemptAndItsWorkersLease(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	reader := postgres.NewAttemptWatchReader(db)
	id, taskID := uuid.New(), uuid.New()
	accepted := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	_, err := db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id, worker_id, deployed_at, last_report)
		VALUES ($1, $2, $3, '{"attempt": 1, "job_name": "dbt-orders"}', now(), 'acme', 'w1', $4, '{"status": "running"}')`,
		id, taskID, uuid.New(), accepted)
	require.NoError(t, err)
	_, err = db.Exec(`INSERT INTO worker_connections (tenant_id, worker_id, held_by_instance, epoch, valid_until)
		VALUES ('acme', 'w1', 'ec-1', 1, now() + interval '1 minute')`)
	require.NoError(t, err)

	a, found, err := reader.ProductionAttempt(ctx, taskID, 1)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, id, a.ID)
	assert.Equal(t, "acme", a.TenantID)
	assert.Equal(t, "w1", a.WorkerID)
	require.NotNil(t, a.AcceptedAt)
	assert.True(t, a.AcceptedAt.Equal(accepted))
	assert.Equal(t, pkgmodel.AttemptStatusRunning, a.Status)
	assert.False(t, a.Ended())
	assert.True(t, a.WorkerUp)
	assert.Nil(t, a.WorkerDownSince)

	down := time.Date(2026, 12, 15, 10, 5, 0, 0, time.UTC)
	_, err = db.Exec(`UPDATE worker_connections SET held_by_instance = NULL, valid_until = NULL, disconnected_since = $1`, down)
	require.NoError(t, err)
	_, err = db.Exec(`UPDATE deployments SET last_report = '{"status": "failed"}' WHERE id = $1`, id)
	require.NoError(t, err)
	a, found, err = reader.Attempt(ctx, id)
	require.NoError(t, err)
	require.True(t, found)
	assert.False(t, a.WorkerUp)
	require.NotNil(t, a.WorkerDownSince)
	assert.True(t, a.WorkerDownSince.Equal(down))
	assert.True(t, a.Ended())

	_, err = db.Exec(`UPDATE worker_connections SET held_by_instance = 'ec-2', valid_until = now() - interval '1 second', disconnected_since = NULL`)
	require.NoError(t, err)
	a, _, err = reader.Attempt(ctx, id)
	require.NoError(t, err)
	assert.False(t, a.WorkerUp, "a lease past its time holds no connection")
	assert.Nil(t, a.WorkerDownSince, "no instance saw the connection close")

	_, found, err = reader.ProductionAttempt(ctx, taskID, 2)
	require.NoError(t, err)
	assert.False(t, found, "another attempt number")
	_, found, err = reader.Attempt(ctx, uuid.New())
	require.NoError(t, err)
	assert.False(t, found)
}

// An attempt not handed to a worker yet reads with no worker and no
// connection.
func TestAttemptWatchReader_AnAttemptWithNoWorkerYet(t *testing.T) {
	db, cleanup := setupPostgres(t)
	defer cleanup()
	id, taskID := uuid.New(), uuid.New()
	_, err := db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id)
		VALUES ($1, $2, $3, '{"attempt": 0, "job_name": "dbt-orders"}', now(), 'acme')`, id, taskID, uuid.New())
	require.NoError(t, err)
	a, found, err := postgres.NewAttemptWatchReader(db).ProductionAttempt(context.Background(), taskID, 0)
	require.NoError(t, err)
	require.True(t, found)
	assert.Empty(t, a.WorkerID)
	assert.Nil(t, a.AcceptedAt)
	assert.Empty(t, a.Status)
	assert.False(t, a.WorkerUp)
}

// seededReader is the Postgres reader with Put and PutLegNode writing the
// rows it reads: the attempt's deployment and its worker's lease.
type seededReader struct {
	*postgres.AttemptWatchReader
	db *sqlx.DB
}

func (r seededReader) Put(t *testing.T, taskID uuid.UUID, attempt int, a model.WatchedAttempt) {
	t.Helper()
	r.insert(t, a, attempt, taskID, "production", nil, nil)
}

// PutLegNode writes a as a row of the validation leg of the release check of
// releaseID, for the node nodeID, with a task id of its own nothing reads.
func (r seededReader) PutLegNode(t *testing.T, releaseID, nodeID string, a model.WatchedAttempt) {
	t.Helper()
	r.insert(t, a, 0, uuid.New(), "validation", releaseID, nodeID)
}

// insert writes the row of the attempt a, of mode mode, and its worker's lease.
func (r seededReader) insert(t *testing.T, a model.WatchedAttempt, attempt int, taskID uuid.UUID, mode string, releaseID, nodeID any) {
	t.Helper()
	var worker, status any
	if a.WorkerID != "" {
		worker = a.WorkerID
	}
	if a.Status != "" {
		status = `{"status": "` + string(a.Status) + `"}`
	}
	var facts any
	if a.CustomerLog != "" {
		facts = fmt.Sprintf(`{"customer_log": %q, "customer_log_complete": %t}`, a.CustomerLog, a.CustomerLogComplete)
	}
	_, err := r.db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id, worker_id, deployed_at,
		last_report, facts, mode, release_id, node_id)
		VALUES ($2, $3, $4, jsonb_build_object('attempt', $1::int, 'job_name', 'dbt-orders'), now(), $5, $6, $7, $8, $9, $10, $11, $12)`,
		attempt, a.ID, taskID, uuid.New(), a.TenantID, worker, a.AcceptedAt, status, facts, mode, releaseID, nodeID)
	require.NoError(t, err)
	if a.WorkerID == "" {
		return
	}
	var held any
	if a.WorkerUp {
		held = "ec-1"
	}
	_, err = r.db.Exec(`INSERT INTO worker_connections (tenant_id, worker_id, held_by_instance, epoch, valid_until, disconnected_since)
		VALUES ($1, $2, $3, 1, CASE WHEN $3::text IS NULL THEN NULL ELSE now() + interval '1 minute' END, $4)
		ON CONFLICT (tenant_id, worker_id) DO UPDATE SET held_by_instance = EXCLUDED.held_by_instance,
		valid_until = EXCLUDED.valid_until, disconnected_since = EXCLUDED.disconnected_since`,
		a.TenantID, a.WorkerID, held, a.WorkerDownSince)
	require.NoError(t, err)
}

// The Postgres reader holds the behaviour every ports.AttemptWatchReader
// shares, as the fake does
// (TestFakeAttemptWatchReader_HoldsTheAttemptWatchReaderContract).
func TestAttemptWatchReader_HoldsTheAttemptWatchReaderContract(t *testing.T) {
	portstest.RunAttemptWatchReaderContract(t, func(t *testing.T) portstest.WatchedAttempts {
		db, cleanup := setupPostgres(t)
		t.Cleanup(cleanup)
		return seededReader{AttemptWatchReader: postgres.NewAttemptWatchReader(db), db: db}
	})
}
