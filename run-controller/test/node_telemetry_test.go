package test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/adapters/redis"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// goldenReport reads the golden task.status.updated:v1 entry name of pkg/events
// as the Redis message run-controller receives, with the ids of its run and task.
func goldenReport(t *testing.T, name string) (entry goredis.XMessage, runID, taskID string) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "pkg", "events", "testdata", name)) //nolint:gosec // G304: a fixed fixture path
	require.NoError(t, err)
	var fixture struct {
		Input struct {
			Payload struct {
				RunID  string `json:"run_id"`
				TaskID string `json:"task_id"`
			} `json:"payload"`
		} `json:"input"`
		Fields map[string]json.RawMessage `json:"fields"`
	}
	require.NoError(t, json.Unmarshal(raw, &fixture))
	values := make(map[string]any, len(fixture.Fields))
	for field, value := range fixture.Fields {
		var text string
		if json.Unmarshal(value, &text) != nil {
			text = string(value)
		}
		values[field] = text
	}
	return goredis.XMessage{ID: "1-0", Values: values}, fixture.Input.Payload.RunID, fixture.Input.Payload.TaskID
}

// plantDispatched stores a run of the default tenant with one task, whose attempt
// 0 was dispatched at dispatchedAt, a quarter of a second after the task was
// ready.
func plantDispatched(t *testing.T, db *sqlx.DB, runID, taskID string, dispatchedAt time.Time) {
	t.Helper()
	_, err := db.Exec(`
		WITH the_run AS (
			INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at, started_at, planned_at, total_task_count)
			VALUES ('default', $1, 'node-telemetry', 'running', $3, $3, $3, 1)
		), the_task AS (
			INSERT INTO tasks (tenant_id, task_id, run_id, project_name, schema_name, table_name, job_name, status, max_retries, node_key, dispatched_at)
			VALUES ('default', $2, $1, 'service-1', 'e2e_schema', 'ftable_e', 'golden', 'dispatched', 3, 'e2e_schema.ftable_e', $3)
		), the_attempt AS (
			INSERT INTO task_attempts (tenant_id, task_id, attempt, job_name, status, dispatched_at)
			VALUES ('default', $2, 0, 'golden', 'dispatched', $3)
		)
		INSERT INTO attempt_telemetry (tenant_id, task_id, attempt, task_ready_at)
		VALUES ('default', $2, 0, $3::timestamptz - interval '250 milliseconds')`, runID, taskID, dispatchedAt)
	require.NoError(t, err)
}

// stoppedClock is a run-controller clock that stands still.
type stoppedClock time.Time

func (c stoppedClock) Now() time.Time { return time.Time(c) }

// What the final report of an attempt tells of its node's work is in the reads
// once the report is applied: the moments of its pod and the split of its runtime
// in its stages, its CPU time and memory, and every query it sent with their
// totals per kind.
func TestNodeTelemetry_TheFinalReportsNumbersAndQueriesComeBackFromTheReads(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	moment := func(second, millisecond int) time.Time {
		return time.Date(2026, 10, 20, 23, 1, second, millisecond*int(time.Millisecond), time.UTC)
	}
	stamp := func(second, millisecond int) *timestamppb.Timestamp {
		return timestamppb.New(moment(second, millisecond))
	}
	entry, runID, taskID := goldenReport(t, "task_status_updated_v1_node_telemetry.json")
	plantDispatched(t, runControllerDB, runID, taskID, moment(20, 100))
	h := newBuiltHarness(runControllerDB)
	factory := func() uow.UnitOfWork {
		return postgres.NewPostgresUnitOfWork(runControllerDB, stoppedClock(moment(52, 120)), h.logger, nil)
	}
	report := redis.NewTaskStatusReportBinding(factory,
		svchandlers.NewAttemptReportHandler(defaultPlanner.Tasks, noRunMetrics{}, noRunMetrics{}, warehouse.SchemaBound, h.logger), h.logger)

	require.NoError(t, report(ctx, entry))

	totals := []*runv1.QueryTotals{
		{Kind: "SELECT", Count: 2, Milliseconds: 300.512, Rows: new(int64(14))},
		{Kind: "CREATE", Count: 1, Milliseconds: 16000},
	}
	wantTelemetry := &runv1.AttemptTelemetry{
		Stages: []*runv1.AttemptStage{
			{Stage: "continuo_lease_wait", State: "ended", Milliseconds: 250},
			{Stage: "continuo_wait", State: "ended", Milliseconds: 887},
			{Stage: "kubernetes_wait", State: "ended", Milliseconds: 369},
			{Stage: "kubernetes_start", State: "ended", Milliseconds: 2962},
			{Stage: "runtime_start", State: "ended", Milliseconds: 8086},
			{Stage: "warehouse_time", State: "ended", Milliseconds: 16301},
			{Stage: "runtime_work", State: "ended", Milliseconds: 3197},
			{Stage: "continuo_end", State: "ended", Milliseconds: 218},
		},
		WholeMilliseconds: 32270,
		TaskReadyAt:       stamp(19, 850), JobCreatedAt: stamp(20, 987), PodHasMachineAt: stamp(21, 356),
		MainContainerStartedAt: stamp(24, 318), CodeStartedAt: stamp(32, 655), RuntimeExitedAt: stamp(51, 902),
		EndRecordedAt: stamp(52, 120),
		PodName:       "service-1-e2e-schema-ftable-e-7f3e1a2b-x7k2m", MachineName: "machine-1", MemoryLimitBytes: new(int64(1 << 30)),
		CpuTimeMilliseconds: new(int64(6412)), MemoryPeakBytes: new(int64(412876800)), QueryTotals: totals,
	}
	attempts, err := runClient.ListRunAttempts(ctx, &runv1.ListRunAttemptsRequest{RunId: runID})
	require.NoError(t, err)
	require.Len(t, attempts.GetAttempts(), 1)
	got := attempts.GetAttempts()[0].GetTelemetry()
	assert.True(t, proto.Equal(wantTelemetry, got), "want %v, got %v", wantTelemetry, got)

	wantQueries := &runv1.ListAttemptQueriesResponse{
		State: "listed",
		Queries: []*runv1.ListedQuery{
			{Position: 1, Kind: "SELECT", Table: "information_schema.tables", SentAfterMilliseconds: 5500, Milliseconds: 250.512, Rows: new(int64(14)), BeforeCodeStart: true},
			{Position: 2, Kind: "CREATE", Table: "e2e_schema.ftable_e", SentAfterMilliseconds: 9125, Milliseconds: 16000},
			{Position: 3, Kind: "SELECT", SentAfterMilliseconds: 25750, Milliseconds: 50, Failed: true},
		},
		TotalCount: 3,
		Totals:     totals,
	}
	queries, err := runClient.ListAttemptQueries(ctx, &runv1.ListAttemptQueriesRequest{TaskId: uuid.MustParse(taskID).String()})
	require.NoError(t, err)
	assert.True(t, proto.Equal(wantQueries, queries), "want %v, got %v", wantQueries, queries)
}
