package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// AttemptWatchReader reads an attempt and its worker's lease for a watch of
// the attempt's live output, in one statement that locks no row: a watch
// reads every few seconds while the worker's reports write the same rows.
type AttemptWatchReader struct {
	db *sqlx.DB
}

var _ ports.AttemptWatchReader = (*AttemptWatchReader)(nil)

// NewAttemptWatchReader returns the reader over db.
func NewAttemptWatchReader(db *sqlx.DB) *AttemptWatchReader { return &AttemptWatchReader{db: db} }

// watchedColumns are the attempt's columns a watch reads, with its worker's
// lease: up while a connection holds it and it is still valid by the
// database's clock.
const watchedColumns = `
	SELECT d.id, d.tenant_id, COALESCE(d.worker_id, '') AS worker_id, d.deployed_at,
	       COALESCE(d.last_report ->> 'status', '') AS status,
	       COALESCE(wc.held_by_instance IS NOT NULL AND wc.valid_until > now(), false) AS worker_up,
	       wc.disconnected_since,
	       COALESCE(d.facts ->> 'customer_log', '') AS customer_log,
	       COALESCE((d.facts ->> 'customer_log_complete')::boolean, false) AS customer_log_complete
	FROM deployments d
	LEFT JOIN worker_connections wc ON wc.tenant_id = d.tenant_id AND wc.worker_id = d.worker_id`

type watchedRow struct {
	ID                uuid.UUID  `db:"id"`
	TenantID          string     `db:"tenant_id"`
	WorkerID          string     `db:"worker_id"`
	DeployedAt        *time.Time `db:"deployed_at"`
	Status            string     `db:"status"`
	WorkerUp          bool       `db:"worker_up"`
	DisconnectedSince *time.Time `db:"disconnected_since"`
	CustomerLog       string     `db:"customer_log"`
	CustomerLogDone   bool       `db:"customer_log_complete"`
}

func (r *AttemptWatchReader) ProductionAttempt(ctx context.Context, taskID uuid.UUID, attempt int) (model.WatchedAttempt, bool, error) {
	return r.read(ctx, watchedColumns+` WHERE d.task_id = $1 AND d.mode = $2 AND d.attempt = $3`,
		taskID, string(model.ModeProduction), attempt)
}

func (r *AttemptWatchReader) Attempt(ctx context.Context, id uuid.UUID) (model.WatchedAttempt, bool, error) {
	return r.read(ctx, watchedColumns+` WHERE d.id = $1`, id)
}

func (r *AttemptWatchReader) read(ctx context.Context, query string, args ...any) (model.WatchedAttempt, bool, error) {
	var row watchedRow
	err := r.db.GetContext(ctx, &row, query, args...)
	if errors.Is(err, sql.ErrNoRows) {
		return model.WatchedAttempt{}, false, nil
	}
	if err != nil {
		return model.WatchedAttempt{}, false, fmt.Errorf("read the watched attempt: %w", err)
	}
	a := model.WatchedAttempt{ID: row.ID, TenantID: row.TenantID, WorkerID: row.WorkerID, AcceptedAt: row.DeployedAt,
		Status: pkgmodel.AttemptStatus(row.Status), WorkerUp: row.WorkerUp, CustomerLog: row.CustomerLog,
		CustomerLogComplete: row.CustomerLogDone}
	if !row.WorkerUp {
		a.WorkerDownSince = row.DisconnectedSince
	}
	return a, true, nil
}
