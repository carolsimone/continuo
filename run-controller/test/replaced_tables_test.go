package test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	svchandlers "github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// scoresRelease promotes a release that holds the Python node raw.<prefix>_scores
// of schedule <prefix>-hourly, which writes its table in mode, and three dbt
// nodes of another project that no run of that schedule would hold by itself: the
// view <prefix>_now on its table, of schedule <prefix>-daily; the dormant view
// <prefix>_top on that view; and the table <prefix>_log on it, also daily.
func scoresRelease(t *testing.T, prefix string, mode model.ModeType) {
	t.Helper()
	scores := scheduledNode("raw", prefix+"_scores", "python-node", prefix+"-hourly")
	scores.ModeType = mode
	below := func(table, materialized, schedule, upstream string) topology.NodeSpec {
		n := scheduledNode("raw", table, "dbt-model", schedule, upstream)
		n.ProjectName, n.ImageTag, n.Materialized = "service-2", "service-2:v4", materialized
		return n
	}
	promoteRelease(t, runControllerDB, scores,
		below(prefix+"_now", "view", prefix+"-daily", "raw."+prefix+"_scores"),
		below(prefix+"_top", "view", "", "raw."+prefix+"_now"),
		below(prefix+"_log", "table", prefix+"-daily", "raw."+prefix+"_now"))
}

// startOn starts a manual run of the default tenant's schedule on Postgres, as
// StartRun starts one, and returns it.
func startOn(t *testing.T, h *builtHarness, schedule string) uuid.UUID {
	t.Helper()
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	id := uuid.New()
	h.inTx(t, func(ctx context.Context, u uow.UnitOfWork) error {
		return svchandlers.NewStartRunHandler(planner, h.logger).StartInTransaction(ctx, u, svchandlers.StartRunInput{
			RunID: id, TenantID: pkgevents.DefaultTenantID, ScheduleName: schedule, Kind: run.KindManual,
			Initiator: identity.FromUserID("okta|alice"), Operation: model.OperationRun,
		})
	})
	return id
}

// plannedRow is a task as the run stores it.
type plannedRow struct {
	NodeKey    string `db:"node_key"`
	Project    string `db:"project_name"`
	Image      string `db:"image_tag"`
	PlanReason string `db:"plan_reason"`
	RebuildOf  string `db:"rebuild_seed_key"`
	Dispatched bool   `db:"dispatched"`
}

func plannedRows(t *testing.T, runID uuid.UUID) []plannedRow {
	t.Helper()
	var rows []plannedRow
	require.NoError(t, runControllerDB.Select(&rows, `
		SELECT node_key, project_name, image_tag, plan_reason, rebuild_seed_key, dispatched_at IS NOT NULL AS dispatched
		FROM tasks WHERE run_id = $1 ORDER BY node_key`, runID))
	return rows
}

// A run of a Python node that replaces its table holds the views below it,
// whatever their schedule, each with the project and the image that build it.
// The node's success leaves them missing and dispatches the first; each view's
// own success ends its outage, and the last one ends the run.
func TestReplacedTable_TheRunHoldsTheViewsBelowItWhateverTheirSchedule(t *testing.T) {
	needServer(t)
	ctx := context.Background()
	h := newBuiltHarness(runControllerDB)
	outages := postgres.NewViewOutageRepository(runControllerDB, nil)
	scoresRelease(t, "rt", model.ModeTypeReplace)
	const scores, now, top topology.NodeKey = "raw.rt_scores", "raw.rt_now", "raw.rt_top"
	missing := func(key topology.NodeKey, runID uuid.UUID) bool {
		o, found, err := outages.Get(ctx, pkgevents.DefaultTenantID, key)
		require.NoError(t, err)
		if found {
			assert.Equal(t, seeds.ViewOutage{Key: key, State: seeds.OutageMissing, Since: o.Since, SeedKey: scores, RunID: runID}, o)
		}
		return found
	}

	runID := startOn(t, h, "rt-hourly")

	assert.Equal(t, []plannedRow{
		{NodeKey: string(now), Project: "service-2", Image: "service-2:v4", RebuildOf: string(scores),
			PlanReason: "rebuild: dropped by the run of raw.rt_scores"},
		{NodeKey: string(scores), Project: "service-1", Image: "service-1:v1", Dispatched: true},
		{NodeKey: string(top), Project: "service-2", Image: "service-2:v4", RebuildOf: string(scores),
			PlanReason: "rebuild: dropped by the run of raw.rt_scores, through raw.rt_now"},
	}, plannedRows(t, runID))
	assert.False(t, missing(now, runID), "the old table and its views stay until the node's run ends")

	h.finish(t, runID, task(runID, scores), run.AttemptSucceeded)
	assert.True(t, missing(now, runID))
	assert.True(t, missing(top, runID))
	assert.True(t, plannedRows(t, runID)[0].Dispatched, "the first view is dispatched")

	h.finish(t, runID, task(runID, now), run.AttemptSucceeded)
	assert.False(t, missing(now, runID))
	assert.True(t, missing(top, runID))

	h.finish(t, runID, task(runID, top), run.AttemptSucceeded)
	assert.False(t, missing(top, runID))
	var status string
	require.NoError(t, runControllerDB.Get(&status, `SELECT status FROM runs WHERE run_id = $1`, runID))
	assert.Equal(t, "succeeded", status)
}

// A node that appends its rows keeps its table, so a run of its schedule is that
// node alone and its success leaves no view missing.
func TestReplacedTable_ARunOfANodeThatAppendsHoldsNoView(t *testing.T) {
	needServer(t)
	h := newBuiltHarness(runControllerDB)
	scoresRelease(t, "ap", model.ModeTypeAppend)

	runID := startOn(t, h, "ap-hourly")
	assert.Equal(t, []plannedRow{{NodeKey: "raw.ap_scores", Project: "service-1", Image: "service-1:v1", Dispatched: true}}, plannedRows(t, runID))

	h.finish(t, runID, task(runID, "raw.ap_scores"), run.AttemptSucceeded)
	assert.Zero(t, countOf(t, runControllerDB, `SELECT count(*) FROM view_outages WHERE seed_key = 'raw.ap_scores'`))
}

// The history of a node says why a run built it again, below a Python node that replaces
// its table and below a seed whose table a full refresh creates again. A task that is in
// the run for its own schedule, or for itself, has no reason.
func TestListNodeTasks_TellsWhyARunBuiltTheNodeAgain(t *testing.T) {
	needServer(t)
	ctx := t.Context()
	h := newBuiltHarness(runControllerDB)
	reasons := func(project, table string) []string {
		resp, err := runClient.ListNodeTasks(ctx, &runv1.ListNodeTasksRequest{ProjectName: project, SchemaName: "raw", TableName: table})
		require.NoError(t, err)
		var out []string
		for _, task := range resp.GetTasks() {
			out = append(out, task.GetPlanReason())
		}
		return out
	}

	scoresRelease(t, "hr", model.ModeTypeReplace)
	startOn(t, h, "hr-hourly")
	assert.Equal(t, []string{"rebuild: dropped by the run of raw.hr_scores"}, reasons("service-2", "hr_now"))
	assert.Equal(t, []string{""}, reasons("service-1", "hr_scores"))

	view := scheduledNode("raw", "hr_rates_view", "dbt-model", "hr-daily", "raw.hr_rates")
	view.Materialized = "view"
	promoteRelease(t, runControllerDB, scheduledNode("raw", "hr_rates", "dbt-seed", ""), view)
	planner := runstart.Planner{Tasks: defaultPlanner.Tasks, Family: warehouse.SchemaBound, Engine: "postgres"}
	_, err := svchandlers.NewRunCommands(h.factory, noRunMetrics{}, planner, h.logger).StartSingleNodeRun(ctx, svchandlers.StartSingleNodeRunCommand{
		RequestID: uuid.New(), StartSingleNodeRunInput: svchandlers.StartSingleNodeRunInput{
			TenantID: pkgevents.DefaultTenantID, Target: run.NodeID{ProjectName: "service-1", SchemaName: "raw", TableName: "hr_rates"},
			MetadataSource: run.MetadataSourceLatest, Operation: model.OperationFullRefresh,
		},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"rebuild: dropped by the load of raw.hr_rates"}, reasons("service-1", "hr_rates_view"))
}
