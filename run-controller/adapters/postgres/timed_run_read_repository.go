package postgres

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRunReadRepository reads the times a schedule got to its end, with the moments of
// every attempt of the tasks that count for it, in one statement.
type TimedRunReadRepository struct {
	db sqlx.QueryerContext
}

var _ repository.TimedRunReader = (*TimedRunReadRepository)(nil)

// NewTimedRunReadRepository returns a TimedRunReadRepository over db.
func NewTimedRunReadRepository(db sqlx.QueryerContext) *TimedRunReadRepository {
	return &TimedRunReadRepository{db: db}
}

// timedRunRow is one attempt of a run, with its task and its run. A task with no
// attempt has one row whose Attempt is nil, and a run with no task that counts one whose
// TaskID is nil too. Of the attempt it holds only what its moments are read from. LastRunID
// is the run in which the schedule got to its end: Run itself, or the one that continues it.
type timedRunRow struct {
	LastRunID   uuid.UUID     `db:"last_run_id"`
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

// countingTasks is the FROM and WHERE of the tasks of the run called runAlias in the
// statement that count for its schedule: t is the task, and n its node in the run's
// release, which has no row when that release is not stored. The OFFSET 0 of a subquery
// over it keeps the planner from joining the tasks any other way than run by run: a run's
// tasks lie together, which the planner does not know, so it would read the whole table
// for the runs of a large schedule.
func countingTasks(runAlias string) string {
	return `
		FROM tasks t
		LEFT JOIN topology_nodes n ON n.tenant_id = $1 AND n.release_id = ` + runAlias + `.release_id AND n.node_key = t.node_key
		WHERE t.tenant_id = $1 AND t.run_id = ` + runAlias + `.run_id
		  AND (n.node_key IS NULL OR n.schedule_name = $2 OR n.node_type = '` + string(model.NodeTypeDbtSeed) + `')`
}

// gotToTheEnd is the condition that the schedule got to its end in the run called
// runAlias in the statement.
func gotToTheEnd(runAlias string) string {
	return `EXISTS (SELECT 1 ` + countingTasks(runAlias) + ` OFFSET 0)
		AND NOT EXISTS (SELECT 1 ` + countingTasks(runAlias) + ` AND t.status <> '` + string(run.TaskStatusSucceeded) + `' OFFSET 0)`
}

// listTimedRuns reads the last $3 times the schedule $2 of the tenant $1 got to its end.
// ends are the runs in which it did, and continued are these and the runs they continue,
// place counting back from the last one. The runs of a schedule are looked at from the
// newest one until there are $3, so a failed run between them costs the look at its tasks
// and no more.
var listTimedRuns = `
	WITH RECURSIVE ends AS (
		SELECT ` + runSummaryColumns + `, source_run_id
		FROM runs r
		WHERE r.tenant_id = $1 AND r.schedule_name = $2 AND r.completed_at IS NOT NULL AND r.operation = 'run'
		  AND ` + gotToTheEnd("r") + `
		  AND (r.source_run_id IS NULL OR NOT EXISTS (
			WITH RECURSIVE earlier AS (
				SELECT e.run_id, e.release_id, e.source_run_id
				FROM runs e WHERE e.tenant_id = $1 AND e.schedule_name = $2 AND e.run_id = r.source_run_id
				UNION ALL
				SELECT e.run_id, e.release_id, e.source_run_id
				FROM earlier JOIN runs e ON e.tenant_id = $1 AND e.schedule_name = $2 AND e.run_id = earlier.source_run_id
			)
			SELECT 1 FROM earlier WHERE ` + gotToTheEnd("earlier") + `
		  ))
		ORDER BY r.created_at DESC, r.run_id
		LIMIT $3
	), continued AS (
		SELECT ends.run_id AS last_run_id, ends.created_at AS last_created_at, 0 AS place, ends.*
		FROM ends
		UNION ALL
		SELECT c.last_run_id, c.last_created_at, c.place + 1, e.*
		FROM continued c
		JOIN LATERAL (
			SELECT ` + runSummaryColumns + `, source_run_id
			FROM runs WHERE tenant_id = $1 AND schedule_name = $2 AND run_id = c.source_run_id
		) e ON true
	)
	SELECT r.last_run_id,
	       r.run_id AS "run.run_id", r.schedule_name AS "run.schedule_name", r.kind AS "run.kind", r.status AS "run.status",
	       r.release_id AS "run.release_id", r.failure_reason AS "run.failure_reason",
	       r.created_at AS "run.created_at", r.completed_at AS "run.completed_at",
	       t.task_id, COALESCE(t.project_name, '') AS project_name, COALESCE(t.schema_name, '') AS schema_name,
	       COALESCE(t.table_name, '') AS table_name, COALESCE(t.node_type, '') AS node_type,
	       t.dispatched_at IS NULL AS refused,
	       a.attempt, a.status, a.failure_reason, a.dispatched_at, a.started_at, a.finished_at, a.last_report_at,
	       k.task_id IS NOT NULL AS keeps_telemetry, k.task_ready_at, k.job_created_at, k.pod_has_machine_at,
	       k.main_container_started_at, k.runtime_exited_at,
	       k.runtime_start_seconds, k.warehouse_time_seconds, k.runtime_work_seconds
	FROM continued r
	LEFT JOIN LATERAL (
		SELECT t.task_id, t.project_name, t.schema_name, t.table_name, t.dispatched_at, n.node_type ` + countingTasks("r") + `
		OFFSET 0
	) t ON true
	LEFT JOIN task_attempts a ON a.tenant_id = $1 AND a.task_id = t.task_id
	` + attemptTelemetryJoin + `
	ORDER BY r.last_created_at DESC, r.last_run_id, r.place, t.task_id, a.attempt`

// ListTimedRuns implements repository.TimedRunReader.
func (r *TimedRunReadRepository) ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	rows, err := r.db.QueryxContext(ctx, listTimedRuns, tenantID, scheduleName, limit)
	if err != nil {
		return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
	}
	defer func() { _ = rows.Close() }()

	var ends []projection.TimedRun
	var current *projection.TimedRun
	var taskID uuid.UUID
	for rows.Next() {
		var row timedRunRow
		if err := rows.StructScan(&row); err != nil {
			return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
		}
		// The rows of one end follow each other: those of the run in which the schedule got
		// there, then those of each run it continues, the newest first.
		if len(ends) == 0 || ends[len(ends)-1].RunID != row.LastRunID {
			ends = append(ends, projection.TimedRun{RunSummary: row.Run.summary()})
			current = &ends[len(ends)-1]
		} else if current.RunID != row.Run.RunID {
			end := &ends[len(ends)-1]
			end.Earlier = append(end.Earlier, projection.TimedRun{RunSummary: row.Run.summary()})
			current = &end.Earlier[len(end.Earlier)-1]
		}
		if row.TaskID == nil {
			continue
		}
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
	for _, end := range ends {
		slices.Reverse(end.Earlier)
	}
	return ends, nil
}
