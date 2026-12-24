package test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
)

// storedTask is a task as the run stores it, for comparison with the
// preview's.
type storedTask struct {
	NodeKey    string `db:"node_key"`
	Operation  string `db:"operation"`
	PlanReason string `db:"plan_reason"`
	RebuildOf  string `db:"rebuild_seed_key"`
	Overrides  bool   `db:"overrides_full_refresh_setting"`
}

// writtenRows counts every row a single-node run writes: runs, tasks, task
// attempts, outbox rows and command records.
func writtenRows(t *testing.T) int {
	t.Helper()
	return countOf(t, runControllerDB, `SELECT (SELECT count(*) FROM runs) + (SELECT count(*) FROM tasks)
		+ (SELECT count(*) FROM task_attempts) + (SELECT count(*) FROM run_controller_outbox)
		+ (SELECT count(*) FROM command_requests)`)
}

// A preview of an operator's full refresh of a seed whose +full_refresh:
// false it overrides, on Postgres, writes nothing and names the tasks the
// start then creates: the seed's load with the override and the rebuild of the
// view below it, each with the operation and plan reason the run stores. The
// table below the seed is no task: it refreshes on its own schedule.
func TestPreviewSingleNodeRun_EqualsTheRunAStartCreatesAndWritesNothing(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	h := newBuiltHarness(runControllerDB)
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	previewer := svchandlers.NewSingleNodeRunPreviewer(planner, h.factory, h.logger)
	commands := svchandlers.NewRunCommands(h.factory, noRunMetrics{}, planner, h.logger)
	keep := false
	seed := scheduledNode("raw", "pv_seed", "dbt-seed", "pv-seed")
	seed.FullRefresh = &keep
	view := scheduledNode("raw", "pv_seed_view", "dbt-model", "pv-daily", "raw.pv_seed")
	view.Materialized = "view"
	table := scheduledNode("raw", "pv_seed_table", "dbt-model", "pv-daily", "raw.pv_seed")
	table.Materialized = "table"
	live := promoteRelease(t, runControllerDB, seed, view, table)
	in := svchandlers.StartSingleNodeRunInput{
		TenantID: pkgevents.DefaultTenantID, Target: run.NodeID{ProjectName: "service-1", SchemaName: "raw", TableName: "pv_seed"},
		MetadataSource: run.MetadataSourceLatest, Operation: model.OperationFullRefresh,
	}

	before := writtenRows(t)
	sel, err := previewer.Preview(ctx, in)
	require.NoError(t, err)
	assert.Equal(t, before, writtenRows(t), "a preview writes nothing")
	assert.Equal(t, live, sel.Stamp)
	assert.Equal(t, []seedreload.Boundary{{Key: "raw.pv_seed_table", Materialized: "table", Schedule: "pv-daily"}}, sel.RefreshOnSchedule())

	started, err := commands.StartSingleNodeRun(ctx, svchandlers.StartSingleNodeRunCommand{RequestID: uuid.New(), StartSingleNodeRunInput: in})
	require.NoError(t, err)
	t.Cleanup(func() { finishRun(t, started.RunID.String()) })
	var stored []storedTask
	require.NoError(t, runControllerDB.Select(&stored, `SELECT node_key, operation, plan_reason, rebuild_seed_key, overrides_full_refresh_setting
		FROM tasks WHERE run_id = $1 ORDER BY node_key`, started.RunID))

	previewed := make([]storedTask, 0, len(sel.Plan.Tasks))
	for _, task := range sel.Plan.Tasks {
		op := model.OperationFullRefresh
		if task.Operation != nil {
			op = *task.Operation
		}
		name := string(op)
		if op == model.OperationRun {
			name = "run"
		}
		previewed = append(previewed, storedTask{NodeKey: string(task.Key), Operation: name, PlanReason: task.Reason,
			RebuildOf: string(task.RebuildOf), Overrides: task.OverridesFullRefreshSetting})
	}
	assert.Equal(t, stored, previewed)
	assert.Equal(t, []storedTask{
		{NodeKey: "raw.pv_seed", Operation: "run", Overrides: true,
			PlanReason: "full refresh requested by an operator; +full_refresh: false is overridden for this run, so the table is dropped and created again"},
		{NodeKey: "raw.pv_seed_view", Operation: "run", RebuildOf: "raw.pv_seed", PlanReason: "rebuild: dropped by the load of raw.pv_seed"},
	}, stored)
}

// PreviewSingleNodeRun is served on RunService: a model's full refresh is the
// model's one task, and a node the live release does not hold is answered
// with the NotFound refusal the start gives.
func TestPreviewSingleNodeRun_IsServedOnRunService(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	live := promoteRelease(t, runControllerDB, scheduledNode("mart", "pv_orders", "dbt-model", "pv-orders"))

	got, err := runClient.PreviewSingleNodeRun(ctx, &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "service-1", SchemaName: "mart", TableName: "pv_orders", MetadataSource: "latest", Operation: "full_refresh",
	})
	require.NoError(t, err)
	assert.Equal(t, live.ReleaseID, got.GetReleaseId())
	assert.Nil(t, got.GetRefusal())
	require.Len(t, got.GetTasks(), 1)
	assert.Equal(t, "pv_orders", got.GetTasks()[0].GetTableName())
	assert.Equal(t, "full_refresh", got.GetTasks()[0].GetOperation())

	ghost, err := runClient.PreviewSingleNodeRun(ctx, &runv1.PreviewSingleNodeRunRequest{
		ProjectName: "service-1", SchemaName: "mart", TableName: "pv_ghost", MetadataSource: "latest", Operation: "full_refresh",
	})
	require.NoError(t, err)
	require.NotNil(t, ghost.GetRefusal())
	assert.Equal(t, "NOT_FOUND", ghost.GetRefusal().GetCode())
	assert.Empty(t, ghost.GetTasks())
}
