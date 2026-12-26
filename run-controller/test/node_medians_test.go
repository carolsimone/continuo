package test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// plantedTask is one task of a node, service-1's table of e2e_schema, whose one
// attempt ended.
type plantedTask struct {
	tenant, table, operation, status string
	// age is how long before the newest task its run was created.
	age time.Duration
	// warehouse, cpu and memory are the attempt's warehouse time, CPU time and
	// memory peak; its other stages last one second in all.
	warehouse, cpu time.Duration
	memory         int64
}

func (p plantedTask) plant(t *testing.T, db *sqlx.DB, newest time.Time) {
	t.Helper()
	_, err := db.Exec(`
		WITH the_run AS (
			INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at, started_at, planned_at, completed_at, total_task_count, operation)
			VALUES ($1, $2, 'node-medians', $5, $6, $6, $6, $6, 1, $4)
		), the_task AS (
			INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries, node_key, dispatched_at, operation)
			VALUES ($1, $3, $2, 'service-1', 'e2e_schema', $10::varchar, 'node-medians', $5, 3, 'e2e_schema.' || $10::varchar, $6, $4)
		), the_attempt AS (
			INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at, last_report_at)
			VALUES ($1, $3, 0, 'node-medians', $5, $6, $6::timestamptz + interval '1 second' + make_interval(secs => $7))
		)
		INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at, job_created_at, pod_has_machine_at, main_container_started_at, runtime_exited_at,
		                               runtime_start_seconds, warehouse_time_seconds, runtime_work_seconds, cpu_time_seconds, memory_peak_bytes)
		VALUES ($1, $3, 0, $6, $6::timestamptz + interval '100 milliseconds', $6::timestamptz + interval '300 milliseconds', $6::timestamptz + interval '600 milliseconds',
		        $6::timestamptz + interval '800 milliseconds' + make_interval(secs => $7), 0.15, $7, 0.05, $8, $9)`,
		p.tenant, uuid.New(), uuid.New(), p.operation, p.status, newest.Add(-p.age), p.warehouse.Seconds(), p.cpu.Seconds(), p.memory, p.table)
	require.NoError(t, err)
}

// A node's medians are of the succeeded runs among its newest 50 tasks of the
// operation asked for, however many tasks the request asks for: a full refresh is
// a run, a test is not, and a task before those 50, another node and another
// tenant's node of the same name do not count.
func TestListNodeTasks_TakesTheMediansOfTheStoredRuns(t *testing.T) {
	needServer(t)
	newest := time.Date(2026, 10, 27, 8, 0, 0, 0, time.UTC)
	tasks := []plantedTask{
		{"default", "node_medians", "test", "succeeded", 0, 9 * time.Second, 9 * time.Second, 900},
		{"default", "another_node", "run", "succeeded", 0, 9 * time.Second, 9 * time.Second, 900},
		{"acme", "node_medians", "run", "succeeded", 0, 9 * time.Second, 9 * time.Second, 900},
		{"default", "node_medians", "run", "succeeded", time.Hour, 1 * time.Second, 700 * time.Millisecond, 100},
		{"default", "node_medians", "full_refresh", "succeeded", 2 * time.Hour, 3 * time.Second, 900 * time.Millisecond, 300},
	}
	for i := range 48 {
		tasks = append(tasks, plantedTask{"default", "node_medians", "run", "failed", time.Duration(3+i) * time.Hour, 9 * time.Second, 9 * time.Second, 900})
	}
	tasks = append(tasks, plantedTask{"default", "node_medians", "run", "succeeded", 100 * time.Hour, 9 * time.Second, 9 * time.Second, 900})
	for _, task := range tasks {
		task.plant(t, runControllerDB, newest)
	}

	ended := func(stage string, ms int64) *runv1.StageMedian {
		return &runv1.StageMedian{Stage: stage, Milliseconds: &runv1.Median{Value: ms, Runs: 2}}
	}
	want := &runv1.NodeMedians{
		Runs: 2,
		Stages: []*runv1.StageMedian{
			ended("continuo_lease_wait", 0), ended("continuo_wait", 100), ended("kubernetes_wait", 200), ended("kubernetes_start", 300),
			ended("runtime_start", 150), ended("warehouse_time", 2000), ended("runtime_work", 50), ended("continuo_end", 200),
		},
		WholeMilliseconds:   &runv1.Median{Value: 3000, Runs: 2},
		CpuTimeMilliseconds: &runv1.Median{Value: 800, Runs: 2},
		MemoryPeakBytes:     &runv1.Median{Value: 200, Runs: 2},
	}
	for limit, listed := range map[int32]int{0: 50, 1: 1} {
		resp, err := runClient.ListNodeTasks(context.Background(), &runv1.ListNodeTasksRequest{
			ProjectName: "service-1", SchemaName: "e2e_schema", TableName: "node_medians", Limit: limit,
		})
		require.NoError(t, err)
		assert.Len(t, resp.GetTasks(), listed, "limit %d", limit)
		assert.True(t, proto.Equal(want, resp.GetMedians()), "limit %d: want %v, got %v", limit, want, resp.GetMedians())
	}
}
