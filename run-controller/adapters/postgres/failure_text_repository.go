package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
	repository "github.com/carolsimone/continuo/run-controller/domain/repository"
)

// FailureTextRepository implements repository.FailureTextRepository over
// task_attempts (error_message, log_s3_key, run_results_uri) and runs. An
// erased part is set to NULL, which every read of an attempt returns as none.
type FailureTextRepository struct {
	db *sqlx.DB
	tx *sqlx.Tx
}

var _ repository.FailureTextRepository = (*FailureTextRepository)(nil)

// errEraseOutsideTransaction refuses a write made with no transaction open.
var errEraseOutsideTransaction = errors.New("erasing failure text needs a transaction")

// NewFailureTextRepository binds the repository to db and tx (nil outside a
// transaction).
func NewFailureTextRepository(db *sqlx.DB, tx *sqlx.Tx) *FailureTextRepository {
	return &FailureTextRepository{db: db, tx: tx}
}

func (r *FailureTextRepository) conn() sqlx.ExtContext {
	if r.tx != nil {
		return r.tx
	}
	return r.db
}

// holdsFailureText is the condition of an attempt row that holds failure
// text: any of its three parts set and not empty.
const holdsFailureText = `(COALESCE(error_message, '') <> '' OR COALESCE(log_s3_key, '') <> '' OR COALESCE(run_results_uri, '') <> '')`

// UnendedRuns returns up to limit of the tenant's pending, running or
// cancelling runs, the oldest first.
func (r *FailureTextRepository) UnendedRuns(ctx context.Context, tenantID string, limit int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	err := sqlx.SelectContext(ctx, r.conn(), &ids, `
		SELECT run_id FROM runs
		WHERE tenant_id = $1 AND status = ANY($2::text[])
		ORDER BY created_at, run_id
		LIMIT $3`, tenantID, pq.Array(activeRunStatuses()), limit)
	if err != nil {
		return nil, fmt.Errorf("list the runs of tenant %s that have not ended: %w", tenantID, err)
	}
	return ids, nil
}

// CountHoldingFailureText counts the tenant's attempts that hold failure text.
func (r *FailureTextRepository) CountHoldingFailureText(ctx context.Context, tenantID string) (int64, error) {
	var n int64
	err := sqlx.GetContext(ctx, r.conn(), &n, `
		SELECT count(*) FROM task_attempts
		WHERE tenant_id = $1 AND `+holdsFailureText, tenantID)
	if err != nil {
		return 0, fmt.Errorf("count the attempts of tenant %s that hold failure text: %w", tenantID, err)
	}
	return n, nil
}

// EraseTenantBatch sets the failure text of up to limit of the tenant's
// attempts that hold some to NULL in one statement, locking the rows it
// picks and waiting for a row another transaction holds.
func (r *FailureTextRepository) EraseTenantBatch(ctx context.Context, tenantID string, limit int) (int64, error) {
	if r.tx == nil {
		return 0, errEraseOutsideTransaction
	}
	res, err := r.tx.ExecContext(ctx, `
		WITH batch AS (
			SELECT task_id, attempt FROM task_attempts
			WHERE tenant_id = $1 AND `+holdsFailureText+`
			ORDER BY task_id, attempt
			LIMIT $2
			FOR UPDATE
		)
		UPDATE task_attempts a
		SET error_message = NULL, log_s3_key = NULL, run_results_uri = NULL
		FROM batch
		WHERE a.tenant_id = $1 AND a.task_id = batch.task_id AND a.attempt = batch.attempt`, tenantID, limit)
	if err != nil {
		return 0, fmt.Errorf("erase the failure text of the attempts of tenant %s: %w", tenantID, err)
	}
	return res.RowsAffected()
}

type attemptStateRow struct {
	TaskID  uuid.UUID `db:"task_id"`
	Attempt int32     `db:"attempt"`
	Status  string    `db:"status"`
	Holds   bool      `db:"holds"`
}

// refArrays returns the task ids and attempt numbers of refs as the two
// parallel arrays the queries unnest.
func refArrays(refs []failuretext.AttemptRef) (taskIDs []string, attempts []int64) {
	taskIDs = make([]string, len(refs))
	attempts = make([]int64, len(refs))
	for i, ref := range refs {
		taskIDs[i] = ref.TaskID.String()
		attempts[i] = int64(ref.Attempt)
	}
	return taskIDs, attempts
}

// FindAttempts reads the tenant's attempts among refs with their status and
// whether they hold failure text, ordered by task id then attempt.
func (r *FailureTextRepository) FindAttempts(ctx context.Context, tenantID string, refs []failuretext.AttemptRef) ([]failuretext.AttemptState, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	taskIDs, attempts := refArrays(refs)
	var rows []attemptStateRow
	err := sqlx.SelectContext(ctx, r.conn(), &rows, `
		SELECT a.task_id, a.attempt, a.status, `+holdsFailureText+` AS holds
		FROM task_attempts a
		JOIN unnest($2::uuid[], $3::int[]) AS ref(task_id, attempt)
		  ON a.task_id = ref.task_id AND a.attempt = ref.attempt
		WHERE a.tenant_id = $1
		ORDER BY a.task_id, a.attempt`, tenantID, pq.Array(taskIDs), pq.Array(attempts))
	if err != nil {
		return nil, fmt.Errorf("find %d named attempts of tenant %s: %w", len(refs), tenantID, err)
	}
	out := make([]failuretext.AttemptState, 0, len(rows))
	for _, row := range rows {
		out = append(out, failuretext.AttemptState{
			Ref:              failuretext.AttemptRef{TaskID: row.TaskID, Attempt: row.Attempt},
			Status:           run.AttemptStatus(row.Status),
			HoldsFailureText: row.Holds,
		})
	}
	return out, nil
}

// EraseAttempts sets the failure text of the tenant's attempts among refs
// that hold some to NULL in one statement.
func (r *FailureTextRepository) EraseAttempts(ctx context.Context, tenantID string, refs []failuretext.AttemptRef) (int64, error) {
	if r.tx == nil {
		return 0, errEraseOutsideTransaction
	}
	if len(refs) == 0 {
		return 0, nil
	}
	taskIDs, attempts := refArrays(refs)
	res, err := r.tx.ExecContext(ctx, `
		UPDATE task_attempts a
		SET error_message = NULL, log_s3_key = NULL, run_results_uri = NULL
		FROM unnest($2::uuid[], $3::int[]) AS ref(task_id, attempt)
		WHERE a.tenant_id = $1 AND a.task_id = ref.task_id AND a.attempt = ref.attempt
		  AND (COALESCE(a.error_message, '') <> '' OR COALESCE(a.log_s3_key, '') <> '' OR COALESCE(a.run_results_uri, '') <> '')`,
		tenantID, pq.Array(taskIDs), pq.Array(attempts))
	if err != nil {
		return 0, fmt.Errorf("erase the failure text of %d named attempts of tenant %s: %w", len(refs), tenantID, err)
	}
	return res.RowsAffected()
}
