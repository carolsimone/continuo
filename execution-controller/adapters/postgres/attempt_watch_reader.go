package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// AttemptWatchReader reads an attempt and its worker's lease for a watch of
// the attempt's live output, and the ids of the attempts a read of live
// numbers names, each in one statement that locks no row: both read every few
// seconds while the worker's reports write the same rows.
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

// productionAttempts finds each named attempt through uq_deployments_task_attempt,
// the unique index of the production attempts by task and number.
const productionAttempts = `
	SELECT d.id, d.task_id, d.attempt
	FROM unnest($1::uuid[], $2::int[]) AS named(task_id, attempt)
	JOIN deployments d ON d.task_id = named.task_id AND d.attempt = named.attempt
	WHERE d.mode = '` + string(model.ModeProduction) + `' AND d.tenant_id = $3`

func (r *AttemptWatchReader) ProductionAttempts(ctx context.Context, tenantID string, named []model.TaskAttempt) (map[model.TaskAttempt]uuid.UUID, error) {
	tasks, numbers := make([]uuid.UUID, len(named)), make([]int, len(named))
	for i, n := range named {
		tasks[i], numbers[i] = n.TaskID, n.Attempt
	}
	var rows []struct {
		ID      uuid.UUID `db:"id"`
		TaskID  uuid.UUID `db:"task_id"`
		Attempt int       `db:"attempt"`
	}
	if err := r.db.SelectContext(ctx, &rows, productionAttempts, pq.Array(tasks), pq.Array(numbers), tenantID); err != nil {
		return nil, fmt.Errorf("read the production attempts of tenant %s: %w", tenantID, err)
	}
	found := make(map[model.TaskAttempt]uuid.UUID, len(rows))
	for _, row := range rows {
		found[model.TaskAttempt{TaskID: row.TaskID, Attempt: row.Attempt}] = row.ID
	}
	return found, nil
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
