//go:build integration

package postgres_test

import (
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/repository/repositorytest"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
)

// plantedTimedRuns reads timed runs in a transaction that is rolled back when the
// test ends, with a way to plant a run in that transaction.
type plantedTimedRuns struct {
	*postgres.TimedRunReadRepository
	tx *sqlx.Tx
}

func (p plantedTimedRuns) PlantRun(t *testing.T, tenantID string, r repositorytest.PlantedRun) {
	t.Helper()
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := p.tx.Exec(query, args...)
		require.NoError(t, err)
	}
	if !r.ReleaseNotStored {
		exec(`INSERT INTO topology_releases (tenant_id, release_id, promotion_seq, topology_uri, topology_sha256)
		      VALUES ($1, $2, 1, 's3://test/topology.json.gz', 'test')`, tenantID, r.ReleaseID)
	}
	exec(`INSERT INTO runs (tenant_id, run_id, schedule_name, kind, status, operation, release_id, failure_reason, source_run_id, created_at, completed_at)
	      VALUES ($1, $2, $3, $4, $5, $6, $7, NULLIF($8, ''), $9, $10, $11)`,
		tenantID, r.RunID, r.ScheduleName, r.Kind, r.Status, cmp.Or(string(r.Operation), "run"), r.ReleaseID, string(r.FailureReason),
		uuid.NullUUID{UUID: r.SourceRunID, Valid: r.SourceRunID != uuid.Nil}, r.CreatedAt, r.CompletedAt)
	for _, task := range r.Tasks {
		taskID, key := uuid.New(), topology.KeyOf(task.SchemaName, task.TableName)
		if !r.ReleaseNotStored {
			exec(`INSERT INTO topology_nodes (tenant_id, release_id, node_key, unique_id, project_name, schema_name, table_name, node_type, schedule_name)
			      VALUES ($1, $2, $3, $3, $4, $5, $6, $7, $8)`,
				tenantID, r.ReleaseID, string(key), task.ProjectName, task.SchemaName, task.TableName, task.NodeType, task.Schedule)
		}
		var dispatchedAt *time.Time
		if len(task.Attempts) > 0 {
			dispatchedAt = task.Attempts[0].DispatchedAt
		}
		exec(`INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, node_key, job_name, status, dispatched_at, max_retries)
		      VALUES ($1, $2, $3, $4, $5, $6, $7, 'job', $8, $9, 2)`,
			tenantID, taskID, r.RunID, task.ProjectName, task.SchemaName, task.TableName, string(key), string(task.Status), dispatchedAt)
		for number, a := range task.Attempts {
			// A refused attempt is stored with the moment it was refused.
			dispatchedAt := cmp.Or(a.DispatchedAt, a.EndRecordedAt)
			exec(`INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, failure_reason, dispatched_at, started_at, finished_at, last_report_at)
			      VALUES ($1, $2, $3, 'job', $4, NULLIF($5, ''), $6, $7, $8, $9)`,
				tenantID, taskID, number, a.Status, string(a.FailureReason), dispatchedAt, a.StartedAt, a.FinishedAt, a.EndRecordedAt)
			if a.Telemetry == nil {
				continue
			}
			k, seconds := a.Telemetry, func(d *time.Duration) *float64 {
				if d == nil {
					return nil
				}
				return new(d.Seconds())
			}
			exec(`INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at, job_created_at, pod_has_machine_at, pod_name,
			                                     main_container_started_at, runtime_exited_at,
			                                     cpu_time_seconds, runtime_start_seconds, warehouse_time_seconds, runtime_work_seconds)
			      VALUES ($1, $2, $3, $4, $5, $6, NULLIF($7, ''), $8, $9, $10, $11, $12, $13)`,
				tenantID, taskID, number, k.TaskReadyAt, k.JobCreatedAt, k.PodHasMachineAt, k.PodName, k.MainContainerStartedAt, k.RuntimeExitedAt,
				seconds(k.Measured.CPUTime), seconds(k.Measured.RuntimeStart), seconds(k.Measured.WarehouseTime), seconds(k.Measured.RuntimeWork))
		}
	}
}

// The Postgres read of timed runs holds the behaviour every TimedRunReader shares.
// Each test plants and reads in one transaction that is rolled back, so its rows are
// seen by no other session.
func TestTimedRunReadRepository_HoldsTheTimedRunContract(t *testing.T) {
	db := newTestDB(t)
	repositorytest.RunTimedRunContract(t, func(t *testing.T) repositorytest.TimedRunStore {
		tx, err := db.BeginTxx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return plantedTimedRuns{TimedRunReadRepository: postgres.NewTimedRunReadRepository(tx), tx: tx}
	})
}
