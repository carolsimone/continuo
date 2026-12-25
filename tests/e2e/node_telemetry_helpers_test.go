package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// verifyNodeTelemetry asserts that the final report of a succeeded single-node
// run's one attempt carries what the telemetry process measured in its pod: the
// three moments of the pod, in the order they happen; what the main container used;
// the split of its runtime, which adds up to the time between the first and the
// last of those moments; and every query it sent. One of them is the INSERT that
// loaded rows rows into the node's table. The list names that table as table,
// which is empty for a dbt node, because dbt's log names no table.
func verifyNodeTelemetry(t *testing.T, ctx context.Context, reports *streamTap, runID uuid.UUID, table string, rows int64) {
	t.Helper()

	final := waitForReport(t, ctx, reports, runID, model.AttemptStatusSucceeded)
	type moment struct {
		name string
		at   *time.Time
	}
	var before moment
	for _, m := range []moment{
		{"its Job was created", final.JobCreatedAt},
		{"its main container started", final.MainContainerStartedAt},
		{"the node's code started", final.CodeStartedAt},
		{"the node's runtime exited", final.RuntimeExitedAt},
	} {
		require.NotNil(t, m.at, "the report tells when %s", m.name)
		if before.at != nil {
			assert.True(t, before.at.Before(*m.at), "%s at %s, and %s after that, at %s", before.name, before.at, m.name, m.at)
		}
		before = m
	}

	node := final.NodeTelemetry
	require.NotNil(t, node, "the report carries the attempt's node telemetry")
	require.NotNil(t, node.CPUTimeSeconds)
	assert.Positive(t, *node.CPUTimeSeconds, "the main container's CPU time")
	require.NotNil(t, node.MemoryPeakBytes)
	assert.Positive(t, *node.MemoryPeakBytes, "the main container's memory peak")

	var split float64
	for name, part := range map[string]*float64{
		"runtime start": node.RuntimeStartSeconds, "warehouse time": node.WarehouseTimeSeconds, "runtime work": node.RuntimeWorkSeconds,
	} {
		require.NotNil(t, part, "the split has the %s", name)
		assert.Positive(t, *part, "the %s", name)
		split += *part
	}
	assert.InDelta(t, final.RuntimeExitedAt.Sub(*final.MainContainerStartedAt).Seconds(), split, 1, "the split adds up to the time the runtime ran")

	var sent int64
	for _, q := range node.QueryTotals {
		sent += q.Count
	}
	assert.Len(t, node.Queries, int(sent), "the list holds every query the totals count")
	var loads []pkgevents.ListedQuery
	for _, q := range node.Queries {
		if q.Kind == "INSERT" {
			loads = append(loads, q)
		}
	}
	require.Len(t, loads, 1, "one INSERT loads the node's table: %+v", node.Queries)
	assert.Equal(t, table, loads[0].Table, "the table the INSERT names")
	require.NotNil(t, loads[0].Rows, "the warehouse reported the INSERT's rows")
	assert.Equal(t, rows, *loads[0].Rows, "the rows the INSERT wrote")
	assert.False(t, loads[0].Failed, "the INSERT succeeded")

	t.Logf("✅ run %s's final report carries its pod's moments, its split of %.3f s and its %d queries", runID, split, sent)
}

// waitForReport waits until reports holds one of run runID with status, and
// returns the last such report it holds by then.
func waitForReport(t *testing.T, ctx context.Context, reports *streamTap, runID uuid.UUID, status model.AttemptStatus) pkgevents.TaskStatusReport {
	t.Helper()
	var last pkgevents.TaskStatusReport
	pollUntil(t, ctx, 30*time.Second, 200*time.Millisecond, func() (bool, error) {
		for _, r := range slices.Backward(reports.ReportsOf(t, runID)) {
			if r.Status == status {
				last = r
				return true, nil
			}
		}
		return false, nil
	}, fmt.Sprintf("task.status.updated:v1 carried no %s report of run %s", status, runID))
	return last
}
