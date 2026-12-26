package postgres

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRunReadRepository reads the runs of a schedule with the moments of every
// attempt of their tasks, in one statement.
type TimedRunReadRepository struct {
	db sqlx.QueryerContext
}

var _ repository.TimedRunReader = (*TimedRunReadRepository)(nil)

// NewTimedRunReadRepository returns a TimedRunReadRepository over db.
func NewTimedRunReadRepository(db sqlx.QueryerContext) *TimedRunReadRepository {
	return &TimedRunReadRepository{db: db}
}

// timedRunRow is one attempt of a run, with its task and its run. A task with no
// attempt has one row whose Attempt is nil, and a run with no task one whose TaskID is
// nil too. Of the attempt it holds only what its moments are read from.
type timedRunRow struct {
	Run         runSummaryRow `db:"run"`
	TaskID      *uuid.UUID    `db:"task_id"`
	ProjectName string        `db:"project_name"`
	SchemaName  string        `db:"schema_name"`
	TableName   string        `db:"table_name"`
	NodeType    string        `db:"node_type"`
	Refused     bool          `db:"refused"`
	attemptReadRow
}

// moments are the moments of the attempt the row holds.
func (r timedRunRow) moments() (stages.Moments, error) {
	telemetry, err := r.telemetry()
	if err != nil {
		return stages.Moments{}, err
	}
	return projection.TaskAttempt{
		Attempt: *r.Attempt, Status: *r.Status, Refused: r.Refused, FailureReason: r.FailureReason,
		DispatchedAt: *r.DispatchedAt, EndRecordedAt: r.endRecordedAt(), StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
		Telemetry: telemetry,
	}.Moments(), nil
}

// ListTimedRuns implements repository.TimedRunReader.
func (r *TimedRunReadRepository) ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	// The tasks are read run by run (OFFSET 0 keeps the planner from joining them any
	// other way): a run's tasks lie together, which the planner does not know, so it
	// would read the whole table for the runs of a large schedule.
	rows, err := r.db.QueryxContext(ctx, `
		WITH newest AS (
			SELECT `+runSummaryColumns+`
			FROM runs
			WHERE tenant_id = $1 AND schedule_name = $2 AND completed_at IS NOT NULL AND operation = 'run'
			ORDER BY created_at DESC, run_id
			LIMIT $3
		)
		SELECT r.run_id AS "run.run_id", r.schedule_name AS "run.schedule_name", r.kind AS "run.kind", r.status AS "run.status",
		       r.release_id AS "run.release_id", r.failure_reason AS "run.failure_reason",
		       r.created_at AS "run.created_at", r.completed_at AS "run.completed_at",
		       t.task_id, COALESCE(t.project_name, '') AS project_name, COALESCE(t.schema_name, '') AS schema_name,
		       COALESCE(t.table_name, '') AS table_name, COALESCE(n.node_type, '') AS node_type,
		       t.dispatched_at IS NULL AS refused,
		       a.attempt, a.status, a.failure_reason, a.dispatched_at, a.started_at, a.finished_at, a.last_report_at,
		       k.task_id IS NOT NULL AS keeps_telemetry, k.task_ready_at, k.job_created_at, k.pod_has_machine_at,
		       k.main_container_started_at, k.runtime_exited_at,
		       k.runtime_start_seconds, k.warehouse_time_seconds, k.runtime_work_seconds
		FROM newest r
		LEFT JOIN LATERAL (
			SELECT task_id, node_key, project_name, schema_name, table_name, dispatched_at
			FROM tasks
			WHERE tenant_id = $1 AND run_id = r.run_id
			OFFSET 0
		) t ON true
		LEFT JOIN topology_nodes n ON n.tenant_id = $1 AND n.release_id = r.release_id AND n.node_key = t.node_key
		LEFT JOIN task_attempts a ON a.tenant_id = $1 AND a.task_id = t.task_id
		`+attemptTelemetryJoin+`
		ORDER BY r.created_at DESC, r.run_id, t.task_id, a.attempt`, tenantID, scheduleName, limit)
	if err != nil {
		return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
	}
	defer func() { _ = rows.Close() }()

	var runs []projection.TimedRun
	var taskID uuid.UUID
	for rows.Next() {
		var row timedRunRow
		if err := rows.StructScan(&row); err != nil {
			return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
		}
		if len(runs) == 0 || runs[len(runs)-1].RunID != row.Run.RunID {
			runs = append(runs, projection.TimedRun{RunSummary: row.Run.summary()})
		}
		if row.TaskID == nil {
			continue
		}
		current := &runs[len(runs)-1]
		if len(current.Tasks) == 0 || taskID != *row.TaskID {
			taskID = *row.TaskID
			current.Tasks = append(current.Tasks, projection.TimedTask{
				ProjectName: row.ProjectName, SchemaName: row.SchemaName, TableName: row.TableName, NodeType: row.NodeType,
			})
		}
		if row.Attempt == nil {
			continue
		}
		moments, err := row.moments()
		if err != nil {
			return nil, fmt.Errorf("read attempt %d of task %s: %w", *row.Attempt, taskID, err)
		}
		task := &current.Tasks[len(current.Tasks)-1]
		task.Attempts = append(task.Attempts, moments)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
	}
	return runs, nil
}
