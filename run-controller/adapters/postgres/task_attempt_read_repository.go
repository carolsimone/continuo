package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// TaskAttemptReadRepository reads a tenant's run's task attempts from
// task_attempts and what they keep of their node telemetry from
// attempt_telemetry, reaching the run through each attempt's task row.
type TaskAttemptReadRepository struct {
	db *sqlx.DB
}

var _ repository.TaskAttemptReader = (*TaskAttemptReadRepository)(nil)

// NewTaskAttemptReadRepository returns a TaskAttemptReadRepository over db.
func NewTaskAttemptReadRepository(db *sqlx.DB) *TaskAttemptReadRepository {
	return &TaskAttemptReadRepository{db: db}
}

type taskAttemptReadRow struct {
	TaskID                  uuid.UUID  `db:"task_id"`
	Attempt                 int        `db:"attempt"`
	JobName                 string     `db:"job_name"`
	Status                  string     `db:"status"`
	Refused                 bool       `db:"refused"`
	FailureClass            *string    `db:"failure_class"`
	FailureReason           *string    `db:"failure_reason"`
	ExitCode                *int       `db:"exit_code"`
	DispatchedAt            time.Time  `db:"dispatched_at"`
	QueuedAt                *time.Time `db:"queued_at"`
	StartedAt               *time.Time `db:"started_at"`
	FinishedAt              *time.Time `db:"finished_at"`
	LastReportAt            *time.Time `db:"last_report_at"`
	ExecutionSeconds        *float64   `db:"execution_seconds"`
	ErrorMessage            *string    `db:"error_message"`
	LogS3Key                *string    `db:"log_s3_key"`
	RunResultsURI           *string    `db:"run_results_uri"`
	DependentsCheckFindings *string    `db:"dependents_check_findings"`
	attemptTelemetryRow
}

// endRecordedAt is when run-controller recorded the attempt's end: an attempt
// that has ended is never saved again, so its last save is the one that ended
// it. Nil while the attempt goes on.
func (r taskAttemptReadRow) endRecordedAt() *time.Time {
	if !run.AttemptStatus(r.Status).IsFinal() {
		return nil
	}
	return r.LastReportAt
}

// ListRunAttempts implements repository.TaskAttemptReader.
func (r *TaskAttemptReadRepository) ListRunAttempts(
	ctx context.Context, tenantID string, runID uuid.UUID, taskID *uuid.UUID, pageSize, pageOffset int,
) ([]projection.TaskAttempt, int, error) {
	const filter = `
		FROM task_attempts a
		JOIN tasks t ON t.tenant_id = a.tenant_id AND t.task_id = a.task_id
		WHERE t.tenant_id = $1 AND t.run_id = $2 AND ($3::uuid IS NULL OR a.task_id = $3)`

	var total int
	if err := r.db.GetContext(ctx, &total, `SELECT count(*)`+filter, tenantID, runID, taskID); err != nil {
		return nil, 0, fmt.Errorf("count attempts of run %s: %w", runID, err)
	}

	// The node telemetry is joined to the page, so a read looks up at most
	// pageSize rows of it, however many attempts the run has.
	var rows []taskAttemptReadRow
	if err := r.db.SelectContext(ctx, &rows, `
		WITH a AS (
			SELECT a.tenant_id, a.task_id, a.attempt, a.job_name, a.status, t.dispatched_at IS NULL AS refused,
			       a.failure_class, a.failure_reason, a.exit_code,
			       a.dispatched_at, a.queued_at, a.started_at, a.finished_at, a.last_report_at, a.execution_seconds,
			       a.error_message, a.log_s3_key, a.run_results_uri, a.dependents_check_findings`+filter+`
			ORDER BY a.task_id, a.attempt
			LIMIT $4 OFFSET $5
		)
		SELECT a.task_id, a.attempt, a.job_name, a.status, a.refused, a.failure_class, a.failure_reason, a.exit_code,
		       a.dispatched_at, a.queued_at, a.started_at, a.finished_at, a.last_report_at, a.execution_seconds,
		       a.error_message, a.log_s3_key, a.run_results_uri, a.dependents_check_findings,
		       `+attemptTelemetryColumns+`
		FROM a `+attemptTelemetryJoin+`
		ORDER BY a.task_id, a.attempt`, tenantID, runID, taskID, pageSize, pageOffset); err != nil {
		return nil, 0, fmt.Errorf("list attempts of run %s: %w", runID, err)
	}

	out := make([]projection.TaskAttempt, 0, len(rows))
	for _, row := range rows {
		findings, err := dependentsCheckFindingsFromColumn(row.DependentsCheckFindings)
		if err != nil {
			return nil, 0, fmt.Errorf("read attempt %d of task %s: %w", row.Attempt, row.TaskID, err)
		}
		out = append(out, projection.TaskAttempt{
			TaskID: row.TaskID, Attempt: row.Attempt, JobName: row.JobName, Status: row.Status, Refused: row.Refused,
			FailureClass: row.FailureClass, FailureReason: row.FailureReason, ExitCode: row.ExitCode,
			DispatchedAt: row.DispatchedAt, EndRecordedAt: row.endRecordedAt(),
			QueuedAt: row.QueuedAt, StartedAt: row.StartedAt, FinishedAt: row.FinishedAt, Telemetry: row.telemetry(),
			ExecutionSeconds: row.ExecutionSeconds, ErrorMessage: row.ErrorMessage,
			LogS3Key: row.LogS3Key, RunResultsURI: row.RunResultsURI, DependentsCheck: findings,
		})
	}
	return out, total, nil
}
