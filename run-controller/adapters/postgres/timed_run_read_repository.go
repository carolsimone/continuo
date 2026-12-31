package postgres

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRunReadRepository reads the times a schedule got to its end, with the moments of
// every attempt of the tasks that count for it. It reads the runs first and then their
// tasks: the runs are complete, so nothing changes in them between the two reads.
type TimedRunReadRepository struct {
	db sqlx.QueryerContext
}

var _ repository.TimedRunReader = (*TimedRunReadRepository)(nil)

// NewTimedRunReadRepository returns a TimedRunReadRepository over db.
func NewTimedRunReadRepository(db sqlx.QueryerContext) *TimedRunReadRepository {
	return &TimedRunReadRepository{db: db}
}

// endRunRow is a run of a time the schedule got to its end. LastRunID is the run in which
// it did: the row's own run, or the one that continues it.
type endRunRow struct {
	LastRunID uuid.UUID `db:"last_run_id"`
	runSummaryRow
}

// timedTaskRow is one attempt of a task, of which it holds only what its moments are read
// from. A task with no attempt has one row whose Attempt is nil. Place is the place of the
// task's run among the runs that were asked for, from 1.
type timedTaskRow struct {
	Place       int       `db:"place"`
	TaskID      uuid.UUID `db:"task_id"`
	ProjectName string    `db:"project_name"`
	SchemaName  string    `db:"schema_name"`
	TableName   string    `db:"table_name"`
	NodeType    string    `db:"node_type"`
	Refused     bool      `db:"refused"`
	attemptReadRow
}

// number is the number of the attempt the row holds, and 0 when it holds none.
func (r *timedTaskRow) number() int {
	if r.Attempt == nil {
		return 0
	}
	return *r.Attempt
}

// moments are the moments of the attempt the row holds.
func (r *timedTaskRow) moments() (stages.Moments, error) {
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

// countsForSchedule is the condition that a task counts for the schedule $2: n is its node
// in the release of its run, which has no row when that release is not stored.
const countsForSchedule = `(n.node_key IS NULL OR n.schedule_name = $2 OR n.node_type = '` + string(model.NodeTypeDbtSeed) + `')`

// countingTasks is the FROM and WHERE of the tasks t of the run called runAlias in the
// statement that count for its schedule. Its OFFSET 0 makes the planner look the node of
// each task up by its key, where it would else read every node of the release for each run:
// it does not know that the first task mostly counts.
func countingTasks(runAlias string) string {
	return `
		FROM tasks t
		LEFT JOIN LATERAL (
			SELECT node_key, schedule_name, node_type FROM topology_nodes
			WHERE tenant_id = $1 AND release_id = ` + runAlias + `.release_id AND node_key = t.node_key OFFSET 0
		) n ON true
		WHERE t.tenant_id = $1 AND t.run_id = ` + runAlias + `.run_id AND ` + countsForSchedule
}

// gotToTheEnd is the condition that the schedule got to its end in the run called
// runAlias in the statement. Every task of a run that succeeded did too, so only in another
// run the status of its tasks is looked at. The OFFSET 0 of each subquery makes the planner
// take the tasks of one run after the other, where it would else read every task: it does
// not know that the tasks of a run lie together.
func gotToTheEnd(runAlias string) string {
	return `EXISTS (SELECT 1 ` + countingTasks(runAlias) + ` OFFSET 0)
		AND (` + runAlias + `.status = '` + string(run.RunStatusSucceeded) + `'
			OR NOT EXISTS (SELECT 1 ` + countingTasks(runAlias) + ` AND t.status <> '` + string(run.TaskStatusSucceeded) + `' OFFSET 0))`
}

// endRunsQuery reads the runs of the last $3 times the schedule $2 of the tenant $1 got to
// its end: the newest time first, and of each time the oldest run first. ends are the runs
// in which it did, and continued are these and the runs they continue, each with how many
// runs it is before the last one (runs_before). The runs of a schedule are looked at from
// the newest one until there are $3, so a failed run between them costs the look at its
// tasks and no more.
var endRunsQuery = `
	WITH RECURSIVE ends AS (
		SELECT ` + runSummaryColumns + `, source_run_id
		FROM runs r
		WHERE r.tenant_id = $1 AND r.schedule_name = $2 AND r.completed_at IS NOT NULL AND r.operation = 'run'
		  AND ` + gotToTheEnd("r") + `
		  AND (r.source_run_id IS NULL OR NOT EXISTS (
			WITH RECURSIVE earlier AS (
				SELECT e.run_id, e.release_id, e.status, e.source_run_id
				FROM runs e WHERE e.tenant_id = $1 AND e.schedule_name = $2 AND e.run_id = r.source_run_id
				UNION ALL
				SELECT e.run_id, e.release_id, e.status, e.source_run_id
				FROM earlier JOIN runs e ON e.tenant_id = $1 AND e.schedule_name = $2 AND e.run_id = earlier.source_run_id
			)
			SELECT 1 FROM earlier WHERE ` + gotToTheEnd("earlier") + `
		  ))
		ORDER BY r.created_at DESC, r.run_id
		LIMIT $3
	), continued AS (
		SELECT ends.run_id AS last_run_id, ends.created_at AS last_created_at, 0 AS runs_before, ends.*
		FROM ends
		UNION ALL
		SELECT c.last_run_id, c.last_created_at, c.runs_before + 1, e.*
		FROM continued c
		JOIN LATERAL (
			SELECT ` + runSummaryColumns + `, source_run_id
			FROM runs WHERE tenant_id = $1 AND schedule_name = $2 AND run_id = c.source_run_id
		) e ON true
	)
	SELECT last_run_id, ` + runSummaryColumns + `
	FROM continued
	ORDER BY last_created_at DESC, last_run_id, runs_before DESC`

// timedTasksQuery reads the tasks that count for the schedule $2 of the runs $3 of the
// tenant $1, whose releases are $4, with their attempts. It looks the attempts up in the
// order of their key, as the next one is then often on the page it has just read. The
// order of the rows is left to the reader: Postgres would sort them all before it sends the
// first one, and so the reader takes them in while Postgres looks the next ones up. The
// inner OFFSET 0 keeps the planner from reading every task, as in gotToTheEnd, and the
// outer one keeps the order of the lookups.
const timedTasksQuery = `
	SELECT t.place, t.task_id, t.project_name, t.schema_name, t.table_name, t.node_type, t.refused,
	       a.attempt, a.status, a.failure_reason, a.dispatched_at, a.started_at, a.finished_at, a.last_report_at,
	       k.task_id IS NOT NULL AS keeps_telemetry, k.task_ready_at, k.job_created_at, k.pod_has_machine_at,
	       k.main_container_started_at, k.runtime_exited_at,
	       k.runtime_start_seconds, k.warehouse_time_seconds, k.runtime_work_seconds
	FROM (
		SELECT r.place, t.task_id, t.project_name, t.schema_name, t.table_name, COALESCE(n.node_type, '') AS node_type,
		       t.dispatched_at IS NULL AS refused
		FROM unnest($3::uuid[], $4::text[]) WITH ORDINALITY AS r(run_id, release_id, place)
		JOIN LATERAL (SELECT * FROM tasks WHERE tenant_id = $1 AND run_id = r.run_id OFFSET 0) t ON true
		LEFT JOIN topology_nodes n ON n.tenant_id = $1 AND n.release_id = r.release_id AND n.node_key = t.node_key
		WHERE ` + countsForSchedule + `
		ORDER BY t.task_id
		OFFSET 0
	) t
	LEFT JOIN task_attempts a ON a.tenant_id = $1 AND a.task_id = t.task_id
	` + attemptTelemetryJoin

// ListTimedRuns implements repository.TimedRunReader.
func (r *TimedRunReadRepository) ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	var runs []endRunRow
	if err := sqlx.SelectContext(ctx, r.db, &runs, endRunsQuery, tenantID, scheduleName, limit); err != nil {
		return nil, fmt.Errorf("list the timed runs of %s: %w", scheduleName, err)
	}
	if len(runs) == 0 {
		return nil, nil
	}
	tasks, err := r.timedTasks(ctx, tenantID, scheduleName, runs)
	if err != nil {
		return nil, fmt.Errorf("list the tasks of the timed runs of %s: %w", scheduleName, err)
	}

	var ends []projection.TimedRun
	var earlier []projection.TimedRun
	for i, row := range runs {
		timed := projection.TimedRun{RunSummary: row.summary(), Tasks: tasks[i]}
		if row.RunID != row.LastRunID {
			earlier = append(earlier, timed)
			continue
		}
		timed.Earlier = earlier
		ends, earlier = append(ends, timed), nil
	}
	return ends, nil
}

// timedTasks are the tasks that count for the schedule of each of runs, in the order of
// runs.
func (r *TimedRunReadRepository) timedTasks(ctx context.Context, tenantID, scheduleName string, runs []endRunRow) ([][]projection.TimedTask, error) {
	runIDs, releaseIDs := make([]uuid.UUID, len(runs)), make([]string, len(runs))
	for i, row := range runs {
		runIDs[i], releaseIDs[i] = row.RunID, stringOrEmpty(row.ReleaseID)
	}
	var rows []*timedTaskRow
	if err := sqlx.SelectContext(ctx, r.db, &rows, timedTasksQuery, tenantID, scheduleName, pq.Array(runIDs), pq.Array(releaseIDs)); err != nil {
		return nil, err
	}
	slices.SortFunc(rows, func(a, b *timedTaskRow) int {
		return cmp.Or(a.Place-b.Place, bytes.Compare(a.TaskID[:], b.TaskID[:]), a.number()-b.number())
	})

	tasks := make([][]projection.TimedTask, len(runs))
	for i, row := range rows {
		ofRun := &tasks[row.Place-1]
		if i == 0 || rows[i-1].Place != row.Place || rows[i-1].TaskID != row.TaskID {
			*ofRun = append(*ofRun, projection.TimedTask{
				ProjectName: row.ProjectName, SchemaName: row.SchemaName, TableName: row.TableName, NodeType: row.NodeType,
			})
		}
		if row.Attempt == nil {
			continue
		}
		moments, err := row.moments()
		if err != nil {
			return nil, fmt.Errorf("read attempt %d of task %s: %w", *row.Attempt, row.TaskID, err)
		}
		task := &(*ofRun)[len(*ofRun)-1]
		task.Attempts = append(task.Attempts, moments)
	}
	return tasks, nil
}
