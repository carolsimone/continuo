package test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// The performance of a schedule is told of its stored runs: the node time of each,
// newest first, and the medians of each node over those that the request asks for. A
// run that only tests and another tenant's run of the same schedule do not count.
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

	resp, err := runClient.GetSchedulePerformance(t.Context(), &runv1.GetSchedulePerformanceRequest{ScheduleName: "node-medians", Runs: 3})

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
		{"failed", 8000, 300, 500, 200, 7000},
		{"succeeded", 4000, 300, 500, 200, 3000},
	}, runs)
	require.Len(t, resp.GetNodes(), 1)
	node := resp.GetNodes()[0]
	assert.Equal(t, "orders", node.GetTableName())
	assert.Equal(t, int32(2), node.GetRuns())
	assert.Equal(t, int64(3000), node.GetWholeMilliseconds().GetValue(), "of 2,000 and 4,000")
	assert.Equal(t, int64(2000), node.GetWarehouseMilliseconds().GetValue(), "of 1,000 and 3,000")
}
