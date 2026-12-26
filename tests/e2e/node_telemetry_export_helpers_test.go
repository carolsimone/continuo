package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// exportHeadersDir holds the headers the workers send their spans with, one file a
// header: tests/e2e/deploy-worker.sh makes the Secret of each worker from it.
const exportHeadersDir = "telemetry-headers"

// verifySpanExport asserts that the worker which ran the attempt of final, the final
// report of a succeeded attempt of a node that runtime builds, sent the attempt's spans
// to the address of node telemetry export, the compose receiver stub-otlp: with the
// header of the Secret, under the names of the span list alone, and with the numbers
// continuo itself was told.
func verifySpanExport(t *testing.T, ctx context.Context, clients *testClients, final pkgevents.TaskStatusReport, runtime model.NodeRuntime) {
	t.Helper()

	var task struct {
		Tenant   string `db:"tenant_id"`
		Project  string `db:"project_name"`
		Schema   string `db:"schema_name"`
		Table    string `db:"table_name"`
		Schedule string `db:"schedule_name"`
		Release  string `db:"release_id"`
	}
	require.NoError(t, clients.runControllerDB.GetContext(ctx, &task, `
		SELECT t.tenant_id, t.project_name, t.schema_name, t.table_name, r.schedule_name, coalesce(r.release_id, '') AS release_id
		FROM tasks t JOIN runs r USING (tenant_id, run_id) WHERE t.task_id = $1`, final.TaskID))
	require.NotEmpty(t, task.Release, "the run runs on a release")
	identity := map[string]any{
		nodetelemetry.AttrTenantID: task.Tenant, nodetelemetry.AttrProjectName: task.Project,
		nodetelemetry.AttrNodeSchema: task.Schema, nodetelemetry.AttrNodeTable: task.Table,
		nodetelemetry.AttrScheduleName: task.Schedule, nodetelemetry.AttrRunID: final.RunID,
		nodetelemetry.AttrTaskID: final.TaskID, nodetelemetry.AttrAttemptNumber: int64(final.Attempt),
		nodetelemetry.AttrReleaseID: task.Release,
	}

	spans := waitForSpans(t, ctx, final)
	listed := tenantAttributes(t)
	root := spans[0]
	assert.Equal(t, nodetelemetry.SpanAttempt, root.GetName(), "the first span is the attempt's")
	assert.Empty(t, root.GetParentSpanId(), "the attempt span is the root of its trace")
	for _, s := range spans {
		told := attributesOf(s.GetAttributes())
		for name, want := range identity {
			assert.Equal(t, want, told[name], "%s of the span %q", name, s.GetName())
		}
		for name := range told {
			assert.Contains(t, listed, name, "the span %q has an attribute that is not in the span list", s.GetName())
		}
	}

	runtimeStart, runtimeWork := nodetelemetry.SpanDbtStart, nodetelemetry.SpanDbtWork
	if runtime == model.NodeRuntimePython {
		runtimeStart, runtimeWork = nodetelemetry.SpanPythonStart, nodetelemetry.SpanPythonWork
	}
	want := []string{nodetelemetry.SpanContinuoWait, nodetelemetry.SpanKubernetesWait, nodetelemetry.SpanKubernetesStart,
		runtimeStart, runtimeWork, nodetelemetry.SpanContinuoEnd}
	if final.Attempt == 0 {
		want = slices.Insert(want, 0, nodetelemetry.SpanContinuoLeaseWait)
	}
	require.GreaterOrEqual(t, len(spans), 1+len(want))
	stages, queries := spans[1:1+len(want)], spans[1+len(want):]
	var names []string
	var stageTimes float64
	end := root.GetStartTimeUnixNano()
	for _, s := range stages {
		names = append(names, s.GetName())
		assert.Equal(t, root.GetSpanId(), s.GetParentSpanId(), "the stage %s is under the attempt", s.GetName())
		assert.Equal(t, end, s.GetStartTimeUnixNano(), "the stage %s starts where the one before it ends", s.GetName())
		end = s.GetEndTimeUnixNano()
		stageTime, known := attributesOf(s.GetAttributes())[nodetelemetry.AttrStageTime].(float64)
		require.True(t, known, "the stage %s has its own time", s.GetName())
		stageTimes += stageTime
	}
	assert.Equal(t, want, names, "the stages of the attempt, in the order they happen")
	assert.Equal(t, root.GetEndTimeUnixNano(), end, "the last stage ends with the attempt")

	require.NotNil(t, final.NodeTelemetry, "the report carries the attempt's node telemetry")
	measured := final.NodeTelemetry.ToDomain()
	of := attributesOf(root.GetAttributes())
	assert.Equal(t, final.PodName, of[nodetelemetry.AttrK8SPodName], "the pod")
	assert.Equal(t, final.MachineName, of[nodetelemetry.AttrK8SNodeName], "the machine")
	require.NotNil(t, measured.CPUTime)
	assert.InDelta(t, measured.CPUTime.Seconds(), of[nodetelemetry.AttrCPUTime], 0.001, "the CPU time")
	require.NotNil(t, measured.MemoryPeakBytes)
	assert.Equal(t, *measured.MemoryPeakBytes, of[nodetelemetry.AttrMemoryPeak], "the memory peak")
	require.NotNil(t, measured.WarehouseTime)
	assert.InDelta(t, measured.WarehouseTime.Seconds(), of[nodetelemetry.AttrWarehouseTime], 0.001, "the warehouse time")
	whole := time.Duration(root.GetEndTimeUnixNano() - root.GetStartTimeUnixNano()) //nolint:gosec // a test's attempt lasts minutes
	assert.InDelta(t, whole.Seconds(), stageTimes+measured.WarehouseTime.Seconds(), 0.01, "the stage times and the warehouse time add up to the attempt")

	require.Len(t, queries, len(measured.Queries), "one span for each query of the list")
	for i, s := range queries {
		q, told := measured.Queries[i], attributesOf(s.GetAttributes())
		assert.Equal(t, strings.TrimSpace(q.Kind+" "+q.Table), s.GetName(), "the name of query %d", q.Position)
		assert.Equal(t, q.Position, told[nodetelemetry.AttrQueryPosition])
		assert.Equal(t, nodetelemetry.DBSystemNamePostgresql, told[nodetelemetry.AttrDBSystemName], "the warehouse of query %d", q.Position)
		if q.Rows != nil {
			assert.Equal(t, *q.Rows, told[nodetelemetry.AttrDBResponseReturnedRows], "the rows of query %d", q.Position)
		}
		parent := stages[slices.Index(want, runtimeWork)]
		if q.BeforeCodeStart {
			parent = stages[slices.Index(want, runtimeStart)]
		}
		assert.Equal(t, parent.GetSpanId(), s.GetParentSpanId(), "query %d is under %s", q.Position, parent.GetName())
	}
	t.Logf("✅ %s's worker exported attempt %d of task %s: its %d stages and %d queries", task.Tenant, final.Attempt, final.TaskID, len(stages), len(queries))
}

// waitForSpans waits until stub-otlp holds the spans of the attempt of final and returns
// them in the order the worker sent them, having asserted that they came with the
// Secret's header, as binary protobuf, under the service name continuo and in one trace.
func waitForSpans(t *testing.T, ctx context.Context, final pkgevents.TaskStatusReport) []*tracepb.Span {
	t.Helper()
	header, err := os.ReadDir(exportHeadersDir)
	require.NoError(t, err)
	require.Len(t, header, 1, "%s holds one header", exportHeadersDir)
	key, err := os.ReadFile(exportHeadersDir + "/" + header[0].Name())
	require.NoError(t, err)

	receiver := getEnv("STUB_OTLP_BASE", "http://stub-otlp:9300")
	var spans []*tracepb.Span
	pollUntil(t, ctx, 30*time.Second, 500*time.Millisecond, func() (bool, error) {
		var received []struct {
			Header http.Header `json:"header"`
			Body   []byte      `json:"body"`
		}
		if err := getJSONInto(receiver+"/received?contains="+url.QueryEscape(final.TaskID), &received); err != nil {
			return false, err
		}
		for _, r := range received {
			var data tracepb.TracesData
			if err := proto.Unmarshal(r.Body, &data); err != nil {
				return false, fmt.Errorf("a request stub-otlp holds: %w", err)
			}
			for _, resource := range data.GetResourceSpans() {
				for _, scope := range resource.GetScopeSpans() {
					for _, s := range scope.GetSpans() {
						told := attributesOf(s.GetAttributes())
						if told[nodetelemetry.AttrTaskID] != final.TaskID || told[nodetelemetry.AttrAttemptNumber] != int64(final.Attempt) {
							continue
						}
						if len(spans) == 0 {
							assert.Equal(t, strings.TrimSpace(string(key)), r.Header.Get(header[0].Name()), "the header of the Secret")
							assert.Equal(t, nodetelemetry.PortContentType, r.Header.Get("Content-Type"))
							assert.Equal(t, nodetelemetry.ServiceNameContinuo, attributesOf(resource.GetResource().GetAttributes())[nodetelemetry.AttrServiceName])
						} else {
							assert.Equal(t, spans[0].GetTraceId(), s.GetTraceId(), "one trace for the attempt")
						}
						spans = append(spans, s)
					}
				}
			}
			// One request holds the whole attempt. A second one with it is the same
			// attempt sent again, after an answer the worker did not get.
			if len(spans) > 0 {
				return true, nil
			}
		}
		return false, nil
	}, fmt.Sprintf("stub-otlp got no span of attempt %d of task %s", final.Attempt, final.TaskID))
	return spans
}

// tenantAttributes are the names of the attributes the span list sends to the tenant.
func tenantAttributes(t *testing.T) []string {
	t.Helper()
	list, err := os.ReadFile("../../pkg/nodetelemetry/spans.yaml")
	require.NoError(t, err)
	var spanList struct {
		Attributes []struct {
			Name string         `yaml:"name"`
			To   map[string]any `yaml:"to"`
		} `yaml:"attributes"`
	}
	require.NoError(t, yaml.Unmarshal(list, &spanList))
	var names []string
	for _, a := range spanList.Attributes {
		if _, sent := a.To["tenant"]; sent {
			names = append(names, a.Name)
		}
	}
	require.NotEmpty(t, names)
	return names
}

// attributesOf reads the attributes of a span or a resource.
func attributesOf(list []*commonpb.KeyValue) map[string]any {
	out := make(map[string]any, len(list))
	for _, a := range list {
		switch v := a.GetValue().GetValue().(type) {
		case *commonpb.AnyValue_StringValue:
			out[a.GetKey()] = v.StringValue
		case *commonpb.AnyValue_IntValue:
			out[a.GetKey()] = v.IntValue
		case *commonpb.AnyValue_DoubleValue:
			out[a.GetKey()] = v.DoubleValue
		case *commonpb.AnyValue_BoolValue:
			out[a.GetKey()] = v.BoolValue
		}
	}
	return out
}
