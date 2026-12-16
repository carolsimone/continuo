//go:build integration

package postgres_test

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
)

// seededErasureStore is the Postgres erasure store with a way to put
// deployments, through the deployments repository, and workers' leases.
type seededErasureStore struct {
	*postgres.ErasureStore
	db *sqlx.DB
}

func (s seededErasureStore) Put(t *testing.T, d *model.Deployment) {
	t.Helper()
	repo := postgres.NewDeploymentsRepository(s.db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, repo.Add(context.Background(), d))
	require.NoError(t, repo.Save(context.Background(), d))
}

func (s seededErasureStore) Connect(t *testing.T, tenantID, workerID string, live bool) {
	t.Helper()
	_, err := s.db.Exec(`INSERT INTO worker_connections (tenant_id, worker_id, held_by_instance, epoch, valid_until)
		VALUES ($1, $2, 'ec-1', 1, CASE WHEN $3 THEN now() + interval '1 minute' ELSE now() - interval '1 minute' END)`,
		tenantID, workerID, live)
	require.NoError(t, err)
}

func newSeededErasureStore(t *testing.T) seededErasureStore {
	db, cleanup := setupPostgres(t)
	t.Cleanup(cleanup)
	return seededErasureStore{ErasureStore: postgres.NewErasureStore(db, slog.New(slog.NewTextHandler(io.Discard, nil))), db: db}
}

// The Postgres store holds the behaviour every ports.ErasureStore shares, as
// the fake does (TestFakeErasureStore_HoldsTheErasureStoreContract): it finds
// deployments by tenant, by task and attempt and by release and node, and
// saves the erased row.
func TestErasureStore_HoldsTheErasureStoreContract(t *testing.T) {
	portstest.RunErasureStoreContract(t, func(t *testing.T) portstest.SeededErasureStore {
		return newSeededErasureStore(t)
	})
}

// An erased row keeps none of the failure text in its columns: the stored
// facts and last report hold no failure message and no log address, and
// error_message, dbt_log_uri and run_results_uri are NULL.
func TestErasureStore_TheErasedRowHoldsNoFailureText(t *testing.T) {
	s := newSeededErasureStore(t)
	ctx := context.Background()
	attempt := portstest.FailedAttempt("acme", uuid.New(), 0, model.StatusDone)
	leg := portstest.FailedLeg("acme", model.ModeValidation, "rel-7", "model.shop.fct_orders", model.StatusDone)
	for _, d := range []*model.Deployment{attempt, leg} {
		s.Put(t, d)
		_, err := d.EraseFailureText()
		require.NoError(t, err)
		require.NoError(t, s.SaveErased(ctx, d))
	}

	var rows []struct {
		ErrorMessage  *string `db:"error_message"`
		DBTLogURI     *string `db:"dbt_log_uri"`
		RunResultsURI *string `db:"run_results_uri"`
		Text          string  `db:"text"`
	}
	require.NoError(t, s.db.Select(&rows, `SELECT error_message, dbt_log_uri, run_results_uri,
		COALESCE(facts::text, '') || COALESCE(last_report::text, '') AS text FROM deployments`))
	require.Len(t, rows, 2)
	for _, r := range rows {
		assert.Nil(t, r.ErrorMessage)
		assert.Nil(t, r.DBTLogURI)
		assert.Nil(t, r.RunResultsURI)
		assert.NotContains(t, r.Text, "jane@example.com")
		assert.NotContains(t, r.Text, "logs/task-executions")
		assert.NotContains(t, r.Text, "run-results/")
		assert.NotContains(t, r.Text, `"message"`)
	}
}
