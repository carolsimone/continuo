package test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// The performance of a schedule is told of its stored runs that succeeded: the node time
// of each, newest first, and the medians of each node over as many as the request asks
// for. A failed run nobody finished, a run that only tests and another tenant's run of the
// same schedule do not count.
func TestGetSchedulePerformance_TellsWhereTheTimeOfTheStoredRunsWent(t *testing.T) {
	needServer(t)
	newest := time.Date(2026, 10, 27, 8, 0, 0, 0, time.UTC)
	for _, task := range []plantedTask{
		{tenant: "acme", table: "orders", operation: "run", status: "succeeded", warehouse: 9 * time.Second},
		{tenant: "default", table: "orders", operation: "test", status: "succeeded", warehouse: 9 * time.Second},
		{tenant: "default", table: "orders", operation: "run", status: "succeeded", age: time.Hour, warehouse: time.Second},
		{tenant: "default", table: "orders", operation: "run", status: "failed", age: 2 * time.Hour, warehouse: 7 * time.Second},
		{tenant: "default", table: "orders", operation: "run", status: "succeeded", age: 3 * time.Hour, warehouse: 3 * time.Second},
		{tenant: "default", table: "orders", operation: "run", status: "succeeded", age: 4 * time.Hour, warehouse: 9 * time.Second},
	} {
		task.plant(t, runControllerDB, newest)
	}

	resp, err := runClient.GetSchedulePerformance(t.Context(), &runv1.GetSchedulePerformanceRequest{ScheduleName: "node-medians", Runs: 2})

	require.NoError(t, err)
	type spent struct {
		status                                          string
		whole, continuo, kubernetes, runtime, warehouse int64
	}
	var runs []spent
	for _, r := range resp.GetRuns() {
		n := r.GetNodeTime()
		runs = append(runs, spent{r.GetRun().GetStatus(), n.GetWholeMilliseconds(), n.GetContinuo().GetMilliseconds(),
			n.GetKubernetes().GetMilliseconds(), n.GetRuntime().GetMilliseconds(), n.GetWarehouse().GetMilliseconds()})
	}
	assert.Equal(t, []spent{
		{"succeeded", 2000, 300, 500, 200, 1000},
		{"succeeded", 4000, 300, 500, 200, 3000},
	}, runs)
	require.Len(t, resp.GetNodes(), 1)
	node := resp.GetNodes()[0]
	assert.Equal(t, "orders", node.GetTableName())
	assert.Equal(t, int32(2), node.GetRuns())
	assert.Equal(t, int64(3000), node.GetWholeMilliseconds().GetValue(), "of 2,000 and 4,000")
	assert.Equal(t, int64(2000), node.GetWarehouseMilliseconds().GetValue(), "of 1,000 and 3,000")
}

// A run of a Python node that replaces its table builds the views below it again, one of
// another schedule and one of none, and then fails at a node of the schedule. The rerun
// that finishes the schedule inherits the views, and the two runs are one entry that says
// nothing of them.
func TestGetSchedulePerformance_ARunAndItsRerunAreOneWithoutTheViewsOutsideTheSchedule(t *testing.T) {
	needServer(t)
	h := newBuiltHarness(runControllerDB)
	const schedule, scores, now, top, report = "sp-hourly", "raw.sp_scores", "raw.sp_now", "raw.sp_top", "raw.sp_report"
	node := func(table, nodeType, schedule string, upstreams ...string) topology.NodeSpec {
		n := scheduledNode("raw", table, nodeType, schedule, upstreams...)
		n.Materialized = "view"
		return n
	}
	pythonNode := scheduledNode("raw", "sp_scores", "python-node", schedule)
	pythonNode.ModeType = model.ModeTypeReplace
	promoteRelease(t, runControllerDB, pythonNode, node("sp_now", "dbt-model", "sp-daily", scores), node("sp_top", "dbt-model", "", now),
		node("sp_report", "dbt-model", schedule, scores))
	performance := func() *runv1.GetSchedulePerformanceResponse {
		resp, err := runClient.GetSchedulePerformance(t.Context(), &runv1.GetSchedulePerformanceRequest{ScheduleName: schedule})
		require.NoError(t, err)
		return resp
	}

	first := startOn(t, h, schedule)
	for _, key := range []topology.NodeKey{scores, now, top} {
		h.finish(t, first, task(first, key), run.AttemptSucceeded)
	}
	h.finish(t, first, task(first, report), run.AttemptFailed)
	assert.Empty(t, performance().GetRuns(), "the schedule has not got to its end")

	second, err := h.rerun(t.Context(), first, identity.FromUserID("okta|alice"))
	require.NoError(t, err)
	h.finish(t, second, task(second, report), run.AttemptSucceeded)

	got := performance()
	require.Len(t, got.GetRuns(), 1)
	entry := got.GetRuns()[0]
	assert.Equal(t, second.String(), entry.GetRun().GetRunId())
	require.Len(t, entry.GetEarlierRuns(), 1)
	assert.Equal(t, first.String(), entry.GetEarlierRuns()[0].GetRunId())
	assert.Equal(t, "failed", entry.GetEarlierRuns()[0].GetStatus())
	assert.NotNil(t, entry.LengthMilliseconds)
	var nodes []string
	for _, n := range got.GetNodes() {
		assert.Equal(t, int32(1), n.GetRuns(), n.GetTableName())
		nodes = append(nodes, n.GetTableName())
	}
	assert.ElementsMatch(t, []string{"sp_scores", "sp_report"}, nodes)
}
