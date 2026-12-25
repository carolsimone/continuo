package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// QueryListRepository reads and deletes the query lists of attempts: the rows of
// attempt_queries, with what attempt_telemetry says of when each list was stored
// and whether it was deleted. saveAttempt stores a list with the end of its
// attempt (storeQueryList).
type QueryListRepository struct {
	db *sqlx.DB
	tx *sqlx.Tx
}

var (
	_ repository.QueryListReader     = (*QueryListRepository)(nil)
	_ repository.QueryListRepository = (*QueryListRepository)(nil)
)

// NewQueryListRepository binds the repository to db and tx (nil outside a
// transaction).
func NewQueryListRepository(db *sqlx.DB, tx *sqlx.Tx) *QueryListRepository {
	return &QueryListRepository{db: db, tx: tx}
}

func (r *QueryListRepository) conn() sqlx.ExtContext {
	if r.tx != nil {
		return r.tx
	}
	return r.db
}

// GetAttemptQueries implements repository.QueryListReader. One statement reads
// the attempt and its list, so both are of the same moment: an attempt that ends
// or loses its list meanwhile is never read half before and half after.
func (r *QueryListRepository) GetAttemptQueries(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int32) (projection.AttemptQueries, error) {
	var row struct {
		Status string `db:"status"`
		attemptTelemetryRow
		ListDeleted bool    `db:"list_deleted"`
		Queries     *string `db:"queries"`
	}
	err := sqlx.GetContext(ctx, r.conn(), &row, `
		SELECT a.status,
		       `+attemptTelemetryColumns+`,
		       COALESCE(k.query_list_deleted, false) AS list_deleted,
		       (SELECT json_agg(json_build_object('position', q.position, 'kind', q.kind, 'table', q.table_name,
		                                          'sent_after_seconds', q.sent_after_seconds, 'time_seconds', q.time_seconds,
		                                          'rows', q.row_count, 'before_code_start', q.before_code_start, 'failed', q.failed)
		                        ORDER BY q.list_index)
		        FROM attempt_queries q
		        WHERE q.tenant_id = a.tenant_id AND q.task_id = a.task_id AND q.attempt = a.attempt) AS queries
		FROM task_attempts a
		`+attemptTelemetryJoin+`
		WHERE a.tenant_id = $1 AND a.task_id = $2 AND a.attempt = $3`, tenantID, taskID, attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return projection.AttemptQueries{}, repository.ErrAttemptNotFound
	}
	if err != nil {
		return projection.AttemptQueries{}, fmt.Errorf("read the queries of attempt %d of task %s: %w", attempt, taskID, err)
	}
	telemetry, err := row.telemetry()
	if err != nil {
		return projection.AttemptQueries{}, fmt.Errorf("read the queries of attempt %d of task %s: %w", attempt, taskID, err)
	}
	queries, err := queryListFromJSON(row.Queries)
	if err != nil {
		return projection.AttemptQueries{}, fmt.Errorf("read the queries of attempt %d of task %s: %w", attempt, taskID, err)
	}
	return projection.AttemptQueries{Status: run.AttemptStatus(row.Status), Telemetry: telemetry, Queries: queries, ListDeleted: row.ListDeleted}, nil
}

// queryListFromJSON reads a list of pkgevents.ListedQuery, the shape a report
// carries it in; nil reads as an empty list.
func queryListFromJSON(s *string) ([]model.ListedQuery, error) {
	if s == nil {
		return nil, nil
	}
	var told pkgevents.NodeTelemetry
	if err := json.Unmarshal([]byte(*s), &told.Queries); err != nil {
		return nil, fmt.Errorf("decode the query list: %w", err)
	}
	return told.ToDomain().Queries, nil
}

// storeQueryList stores queries, at least one, as the query list of the tenant's
// attempt at storedAt, with one statement over arrays: a row per query, and in
// the attempt's attempt_telemetry row the time the list's age counts from. It
// stores nothing for an attempt that was given a list before, or that keeps no
// node telemetry.
func storeQueryList(ctx context.Context, tx *sqlx.Tx, tenantID string, taskID uuid.UUID, attempt int32, queries []model.ListedQuery, storedAt time.Time) error {
	n := len(queries)
	positions, kinds, tables := make([]int64, n), make([]string, n), make([]string, n)
	sentAfter, times, rows := make([]float64, n), make([]float64, n), make([]*int64, n)
	beforeCodeStart, failed := make([]bool, n), make([]bool, n)
	for i, q := range pkgevents.NodeTelemetryOf(&model.NodeTelemetry{Queries: queries}).Queries {
		positions[i], kinds[i], tables[i] = q.Position, q.Kind, q.Table
		sentAfter[i], times[i], rows[i] = q.SentAfterSeconds, q.TimeSeconds, q.Rows
		beforeCodeStart[i], failed[i] = q.BeforeCodeStart, q.Failed
	}
	if _, err := tx.ExecContext(ctx, `
		WITH kept AS (
			UPDATE attempt_telemetry SET query_list_stored_at = $4
			WHERE tenant_id = $1 AND task_id = $2 AND attempt = $3 AND query_list_stored_at IS NULL
			RETURNING tenant_id, task_id, attempt
		)
		INSERT INTO attempt_queries (
			tenant_id, task_id, attempt, list_index, position, kind, table_name,
			sent_after_seconds, time_seconds, row_count, before_code_start, failed)
		SELECT kept.tenant_id, kept.task_id, kept.attempt, q.list_index, q.position, q.kind, NULLIF(q.table_name, ''),
		       q.sent_after_seconds, q.time_seconds, q.row_count, q.before_code_start, q.failed
		FROM kept CROSS JOIN
		     unnest($5::bigint[], $6::text[], $7::text[], $8::float8[], $9::float8[], $10::bigint[], $11::boolean[], $12::boolean[])
		         WITH ORDINALITY
		         AS q(position, kind, table_name, sent_after_seconds, time_seconds, row_count, before_code_start, failed, list_index)`,
		tenantID, taskID, attempt, storedAt, pq.Array(positions), pq.Array(kinds), pq.Array(tables),
		pq.Array(sentAfter), pq.Array(times), pq.Array(rows), pq.Array(beforeCodeStart), pq.Array(failed)); err != nil {
		return fmt.Errorf("store the %d queries of attempt %d of task_id %s: %w", n, attempt, taskID, err)
	}
	return nil
}

// DeleteStoredBefore implements repository.QueryListRepository with one
// statement. idx_attempt_telemetry_query_list_age gives it the oldest lists, and
// the primary key of attempt_queries the rows of each, so it reads no list it
// keeps. It leaves out the lists another deletion holds.
func (r *QueryListRepository) DeleteStoredBefore(ctx context.Context, storedBefore time.Time, limit int) (int64, error) {
	res, err := r.conn().ExecContext(ctx, `
		WITH due AS (
			SELECT tenant_id, task_id, attempt FROM attempt_telemetry
			WHERE query_list_stored_at < $1 AND NOT query_list_deleted
			ORDER BY query_list_stored_at
			LIMIT $2
			FOR UPDATE SKIP LOCKED
		), gone AS (
			DELETE FROM attempt_queries q USING due
			WHERE q.tenant_id = due.tenant_id AND q.task_id = due.task_id AND q.attempt = due.attempt
		)
		UPDATE attempt_telemetry k SET query_list_deleted = true
		FROM due
		WHERE k.tenant_id = due.tenant_id AND k.task_id = due.task_id AND k.attempt = due.attempt`, storedBefore, limit)
	if err != nil {
		return 0, fmt.Errorf("delete the query lists stored before %s: %w", storedBefore.Format(time.RFC3339), err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count the query lists deleted: %w", err)
	}
	return n, nil
}
