package e2e

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// verifyNodeTelemetry asserts that the final report of a succeeded single-node
// run's one attempt carries what the telemetry process measured in its pod: the
// three moments of the pod, in the order they happen; what the main container used;
// the split of its runtime, which adds up to the time between the first and the
// last of those moments; and every query it sent. One of them is the INSERT that
// loaded rows rows into the node's table. The list names that table as table,
// which is empty for a dbt node, because dbt's log names no table. run-controller
// returns the same list for the attempt, and the ui's HTTP API the same numbers and
// the same list. The memory limit of the attempt's Job reached them too
// (verifyMemoryLimit). The worker sent the attempt's spans to the address of node
// telemetry export (verifySpanExport).
func verifyNodeTelemetry(t *testing.T, ctx context.Context, clients *testClients, reports *streamTap, runID uuid.UUID, table string, rows int64) {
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

	stored, err := clients.runClient.ListAttemptQueries(ctx, &runv1.ListAttemptQueriesRequest{TaskId: final.TaskID, Attempt: final.Attempt})
	require.NoError(t, err, "read the attempt's query list from run-controller")
	assert.Equal(t, string(model.QueryListStateListed), stored.GetState())
	assert.Equal(t, sent, stored.GetTotalCount(), "how many queries the attempt sent")
	microseconds := func(ms float64) time.Duration { return time.Duration(math.Round(ms*1000)) * time.Microsecond }
	var listed []model.ListedQuery
	for _, q := range stored.GetQueries() {
		listed = append(listed, model.ListedQuery{
			Position: q.GetPosition(), Kind: q.GetKind(), Table: q.GetTable(),
			SentAfter: microseconds(q.GetSentAfterMilliseconds()), Time: microseconds(q.GetMilliseconds()),
			Rows: q.Rows, BeforeCodeStart: q.GetBeforeCodeStart(), Failed: q.GetFailed(),
		})
	}
	measured := node.ToDomain()
	assert.Equal(t, measured.Queries, listed, "run-controller returns the query list the report carried")

	used := uiAttemptOf(t, clients, runID).Telemetry
	assert.Equal(t, new(measured.CPUTime.Milliseconds()), used.CPUTimeMilliseconds, "the CPU time the ui tells")
	assert.Equal(t, measured.MemoryPeakBytes, used.MemoryPeakBytes, "the memory peak the ui tells")
	assert.Equal(t, &sent, used.QueryCount, "how many queries the ui counts")
	verifyUIQueries(t, clients, stored, final.TaskID, final.Attempt)

	runtime, mainContainer := model.NodeRuntimeDbt, "dbt-job"
	if table != "" {
		runtime, mainContainer = model.NodeRuntimePython, "python-job"
	}
	limit := verifyMemoryLimit(t, ctx, runID, mainContainer)
	assert.Equal(t, &limit, used.MemoryLimitBytes, "the memory limit the ui tells")
	assert.LessOrEqual(t, *node.MemoryPeakBytes, limit, "the main container's memory peak is within its limit")
	verifySpanExport(t, ctx, clients, final, runtime)

	t.Logf("✅ run %s's final report carries its pod's moments, its split of %.3f s and its %d queries", runID, split, sent)
}

// verifyMemoryLimit asserts that `continuo run attempts` prints for the one attempt of the
// run the memory limit its main container, named mainContainer, has in the Job Kubernetes
// holds, and returns that limit in bytes.
func verifyMemoryLimit(t *testing.T, ctx context.Context, runID uuid.UUID, mainContainer string) int64 {
	t.Helper()
	quantity := jobContainersOf(t, ctx, "run-id="+runID.String())[mainContainer].MemoryLimit
	limit := bytesOf(t, quantity)

	var printed struct {
		Attempts []struct {
			Telemetry struct {
				MemoryLimitBytes *int64 `json:"memory_limit_bytes"`
			} `json:"telemetry"`
		} `json:"attempts"`
	}
	env := []string{"CONTINUO_RUN_CONTROLLER_ADDR=" + getEnv("RUN_CONTROLLER_HOST", "run-controller") + ":50051"}
	runCLI(t, ctx, buildCLI(t, ctx), env, &printed, "run", "attempts", runID.String())
	require.Len(t, printed.Attempts, 1)
	assert.Equal(t, &limit, printed.Attempts[0].Telemetry.MemoryLimitBytes, "the memory limit continuo run attempts prints for a Job of %s", quantity)
	return limit
}

// bytesOf is the number of bytes of quantity, an amount of memory in the units the workers of
// the suite have their Job sizes in, such as 2Gi and 512Mi.
func bytesOf(t *testing.T, quantity string) int64 {
	t.Helper()
	for unit, bytes := range map[string]int64{"Mi": 1 << 20, "Gi": 1 << 30} {
		if number, ok := strings.CutSuffix(quantity, unit); ok {
			n, err := strconv.ParseInt(number, 10, 64)
			require.NoError(t, err, "an amount of memory: %q", quantity)
			return n * bytes
		}
	}
	require.Failf(t, "no amount of memory in Mi or Gi", "%q", quantity)
	return 0
}

// verifyUIQueries asserts that the ui's HTTP API tells of an attempt's queries what
// run-controller does, and no more. The ui's answer has the fields of run-controller's,
// so it is read as that message: a field the message does not have, such as one with a
// query's text, fails the read. The two texts it has of a query cannot be that text: the
// kind is one of a closed list, and the table is a name, with no space in it.
func verifyUIQueries(t *testing.T, clients *testClients, stored *runv1.ListAttemptQueriesResponse, taskID string, attempt int32) {
	t.Helper()
	answer, err := getBody(fmt.Sprintf("%s/api/attempts/%s/%d/queries", clients.uiBase, taskID, attempt))
	require.NoError(t, err)
	var told runv1.ListAttemptQueriesResponse
	require.NoError(t, protojson.Unmarshal(answer, &told), "the ui's answer: %s", answer)
	assert.True(t, proto.Equal(stored, &told), "run-controller tells %v, and the ui %s", stored, answer)
	for _, q := range told.GetQueries() {
		assert.Contains(t, nodetelemetry.DBOperationNameValues, q.GetKind(), "the kind of query %d", q.GetPosition())
		assert.NotRegexp(t, `\s`, q.GetTable(), "the table of query %d", q.GetPosition())
	}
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
