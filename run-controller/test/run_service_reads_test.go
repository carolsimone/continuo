package test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// RunService serves the reads of a run StartRun created, and treats another
// tenant's run as one that does not exist. The node list and the name
// suggestions hold the live release's dormant node, which never ran, beside
// the run's node.
func TestRunService_ServesTheReadsOfAManualRun(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	const schedule = "run-service-reads"
	promoteRelease(t, runControllerDB,
		scheduledNode("mart", "run_service_reads", "dbt-model", schedule),
		scheduledNode("mart", "run_service_reads_dormant", "dbt-model", ""))
	runID := startRun(t, schedule)

	got, err := runClient.GetRun(ctx, &runv1.GetRunRequest{RunId: runID})
	require.NoError(t, err)
	assert.Equal(t, runID, got.GetRun().GetRunId())
	assert.Equal(t, schedule, got.GetRun().GetScheduleName())
	assert.Equal(t, "manual", got.GetRun().GetKind())
	assert.Equal(t, "running", got.GetRun().GetStatus())
	assert.NotEmpty(t, got.GetRun().GetReleaseId())
	assert.NotNil(t, got.GetRun().GetLastProgressAt())

	tasks, err := runClient.ListTasks(ctx, &runv1.ListTasksRequest{RunId: runID})
	require.NoError(t, err)
	require.Equal(t, int32(1), tasks.GetTotalCount())
	task := tasks.GetTasks()[0]
	assert.Equal(t, runID, task.GetRunId())
	assert.Equal(t, "dispatched", task.GetStatus())

	attempts, err := runClient.ListRunAttempts(ctx, &runv1.ListRunAttemptsRequest{RunId: runID, TaskId: task.GetTaskId()})
	require.NoError(t, err)
	require.Len(t, attempts.GetAttempts(), 1)
	assert.Equal(t, "dispatched", attempts.GetAttempts()[0].GetStatus())

	graph, err := runClient.GetRunGraph(ctx, &runv1.GetRunGraphRequest{RunId: runID})
	require.NoError(t, err)
	require.Len(t, graph.GetNodes(), 1)
	assert.Equal(t, task.GetTaskId(), graph.GetNodes()[0].GetTaskId())
	assert.Equal(t, schedule, graph.GetNodes()[0].GetScheduleName())
	assert.NotZero(t, graph.GetRunPromotionSeq())

	nodeTasks, err := runClient.ListNodeTasks(ctx, &runv1.ListNodeTasksRequest{
		ProjectName: task.GetProjectName(), SchemaName: task.GetSchemaName(), TableName: task.GetTableName(),
	})
	require.NoError(t, err)
	require.NotEmpty(t, nodeTasks.GetTasks())
	assert.Equal(t, runID, nodeTasks.GetTasks()[0].GetRunId())
	assert.Equal(t, "running", nodeTasks.GetTasks()[0].GetRunStatus())

	nodes, err := runClient.ListNodes(ctx, &runv1.ListNodesRequest{Search: task.GetTableName()})
	require.NoError(t, err)
	require.NotEmpty(t, nodes.GetNodes())
	assert.GreaterOrEqual(t, nodes.GetNodes()[0].GetTaskCount(), int32(1))
	assert.Equal(t, "dbt-model", nodes.GetNodes()[0].GetNodeType())
	assert.False(t, nodes.GetNodes()[0].GetDormant())
	assert.NotEmpty(t, nodes.GetNodes()[0].GetLastRunAt())
	dormant, err := runClient.ListNodes(ctx, &runv1.ListNodesRequest{DormantOnly: true})
	require.NoError(t, err)
	assert.Equal(t, int32(1), dormant.GetTotalCount(), "the live release's one dormant node")
	require.Len(t, dormant.GetNodes(), 1)
	d := dormant.GetNodes()[0]
	assert.Equal(t, "run_service_reads_dormant", d.GetTableName())
	assert.True(t, d.GetDormant())
	assert.Zero(t, d.GetTaskCount())
	assert.Empty(t, d.GetLastRunAt(), "the dormant node never ran")

	names, err := runClient.ListNodeNames(ctx, &runv1.ListNodeNamesRequest{ProjectName: task.GetProjectName()})
	require.NoError(t, err)
	assert.Contains(t, names.GetTableNames(), task.GetTableName())
	assert.Contains(t, names.GetTableNames(), "run_service_reads_dormant", "a dormant node that never ran is suggested")
	projects, err := runClient.ListNodeProjects(ctx, &runv1.ListNodeProjectsRequest{})
	require.NoError(t, err)
	assert.Contains(t, projects.GetProjectNames(), task.GetProjectName())

	drifts, err := runClient.ListActiveRunDrifts(ctx, &runv1.ListActiveRunDriftsRequest{})
	require.NoError(t, err)
	var driftRuns []string
	for _, d := range drifts.GetActiveRuns() {
		driftRuns = append(driftRuns, d.GetRunId())
	}
	assert.Contains(t, driftRuns, runID)

	schedules, err := runClient.ListSchedules(ctx, &runv1.ListSchedulesRequest{})
	require.NoError(t, err)
	var summary *runv1.ScheduleSummary
	for _, s := range schedules.GetSchedules() {
		if s.GetScheduleName() == schedule {
			summary = s
		}
	}
	require.NotNil(t, summary)
	assert.True(t, summary.GetHasActiveRun())
	assert.Equal(t, runID, summary.GetLastRunId())

	_, err = runClient.CancelRun(ctx, &runv1.CancelRunRequest{RunId: runID, CancelledBy: "test"})
	require.NoError(t, err)
	listed, err := runClient.ListRuns(ctx, &runv1.ListRunsRequest{ScheduleName: schedule})
	require.NoError(t, err)
	assert.Zero(t, listed.GetTotalCount(), "a cancelling run is not completed yet")
}

// A run of another tenant is a run that does not exist: GetRun is NotFound and
// the run's lists are empty.
func TestRunService_AnotherTenantsRunDoesNotExist(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	runID := uuid.New()
	_, err := runControllerDB.ExecContext(ctx, `
		INSERT INTO runs (tenant_id, run_id, schedule_name, status, created_at) VALUES ('acme', $1, $2, 'running', $3)`,
		runID, "acme-"+runID.String()[:8], time.Now())
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = runControllerDB.Exec(`DELETE FROM runs WHERE tenant_id = 'acme' AND run_id = $1`, runID)
	})

	_, err = runClient.GetRun(ctx, &runv1.GetRunRequest{RunId: runID.String()})
	assert.Equal(t, codes.NotFound, status.Code(err))
	tasks, err := runClient.ListTasks(ctx, &runv1.ListTasksRequest{RunId: runID.String()})
	require.NoError(t, err)
	assert.Zero(t, tasks.GetTotalCount())
	graph, err := runClient.GetRunGraph(ctx, &runv1.GetRunGraphRequest{RunId: runID.String()})
	require.NoError(t, err)
	assert.Empty(t, graph.GetNodes())
}
