package telemetryport_test

import (
	"bytes"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// told is what the port reads from message, posted to path.
func told(t *testing.T, path string, message proto.Message) telemetry.Request {
	t.Helper()
	body, err := proto.Marshal(message)
	require.NoError(t, err)
	return toldBy(t, path, body)
}

func toldBy(t *testing.T, path string, body []byte) telemetry.Request {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set("Content-Type", nodetelemetry.PortContentType)
	read, refusal := telemetryport.Read(httptest.NewRecorder(), request)
	require.Nil(t, refusal)
	return read
}

// The two requests in testdata are the last send of a real run: mask, built
// for Linux, ran a command that used the CPU for more than a second in a
// container. protoc --decode_raw gives the numbers below.
func TestTheLastSendOfMaskIsRead(t *testing.T) {
	recorded := func(name string) []byte {
		body, err := fs.ReadFile(os.DirFS("testdata"), name)
		require.NoError(t, err)
		return body
	}
	started, read := time.Unix(0, 1798097257949314436), time.Unix(0, 1798097259258725390)

	metrics := toldBy(t, nodetelemetry.PortMetricsPath, recorded("last-send-metrics.binpb"))
	traces := toldBy(t, nodetelemetry.PortTracesPath, recorded("last-send-traces.binpb"))

	assert.Equal(t, telemetry.Request{Kind: telemetry.KindMetrics, Usage: telemetry.Usage{
		WorkingSet: &telemetry.Reading[int64]{Value: 22589440, At: read},
		MemoryPeak: &telemetry.Reading[int64]{Value: 26406912, At: read},
		CPUTime:    &telemetry.Reading[time.Duration]{Value: 1462339 * time.Microsecond, At: read},
	}}, metrics)
	assert.Equal(t, telemetry.Request{Kind: telemetry.KindTraces, Runtime: &telemetry.Runtime{
		Started: started, Ended: time.Unix(0, 1798097259258530972), LastSend: true, ClockOffset: ptr(79043 * time.Nanosecond),
	}}, traces)
}

func ptr[T any](v T) *T { return &v }

func text(name, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: name, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func whole(name string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: name, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: value}}}
}

func double(name string, value float64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: name, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: value}}}
}

func boolean(name string, value bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: name, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: value}}}
}

func trace(spans ...*tracepb.Span) *tracepb.TracesData {
	return &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}}}
}

func measured(metrics ...*metricspb.Metric) *metricspb.MetricsData {
	return &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: metrics}}}}}
}

// sent is the send of a dbt node that has every name the span list sends to
// the worker, and tells is what the worker reads from it.
func sent() (*tracepb.Span, *tracepb.Span) {
	runtime := &tracepb.Span{Name: nodetelemetry.SpanRuntime, SpanId: []byte("runtime!"), StartTimeUnixNano: 1_000, EndTimeUnixNano: 9_000,
		Attributes: []*commonpb.KeyValue{
			double(nodetelemetry.AttrWarehouseTime, 1.5), double(nodetelemetry.AttrRuntimeStartTime, 0.25), double(nodetelemetry.AttrRuntimeWorkTime, 2),
			text(nodetelemetry.AttrNodeRuntime, "dbt"), double(nodetelemetry.AttrMachineClockOffset, -0.5), boolean(nodetelemetry.AttrLastSend, true),
			boolean(nodetelemetry.AttrWholeQueryList, true)},
		Events: []*tracepb.Span_Event{
			{Name: nodetelemetry.EventNodeCodeStart, TimeUnixNano: 4_000},
			{Name: nodetelemetry.EventQueryTotals, TimeUnixNano: 9_000, Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "SELECT"),
				whole(nodetelemetry.AttrQueryCount, 12), double(nodetelemetry.AttrQueryTime, 1.25), whole(nodetelemetry.AttrQueryRows, 340)}},
			{Name: nodetelemetry.EventQueryWaiting, TimeUnixNano: 7_000, Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "MERGE"),
				whole(nodetelemetry.AttrQueryPosition, 13)}},
		}}
	query := &tracepb.Span{Name: "INSERT analytics.orders", Kind: tracepb.Span_SPAN_KIND_CLIENT, SpanId: []byte("\x01\x02\x03\x04\x05\x06\x07\xff"),
		ParentSpanId: []byte("runtime!"), StartTimeUnixNano: 5_000, EndTimeUnixNano: 6_000,
		Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "INSERT"), text(nodetelemetry.AttrDBCollectionName, "analytics.orders"),
			whole(nodetelemetry.AttrDBResponseReturnedRows, 7), text(nodetelemetry.AttrErrorType, nodetelemetry.ErrorTypeOther), whole(nodetelemetry.AttrQueryPosition, 3),
			boolean(nodetelemetry.AttrQueryBeforeCodeStart, true)}}
	return runtime, query
}

func tells() telemetry.Request {
	return telemetry.Request{Kind: telemetry.KindTraces,
		Runtime: &telemetry.Runtime{Started: time.Unix(0, 1_000), Ended: time.Unix(0, 9_000), LastSend: true, WholeQueryList: true, ClockOffset: ptr(-500 * time.Millisecond),
			Program: model.NodeRuntimeDbt, CodeStarted: ptr(time.Unix(0, 4_000)), WarehouseTime: ptr(1500 * time.Millisecond),
			StartTime: ptr(250 * time.Millisecond), WorkTime: ptr(2 * time.Second),
			Totals:  []model.QueryTotals{{Kind: "SELECT", Count: 12, Time: 1250 * time.Millisecond, Rows: ptr(int64(340))}},
			Waiting: &telemetry.Query{Kind: "MERGE", Position: 13, Sent: time.Unix(0, 7_000)}},
		Queries: []telemetry.Query{{ID: "01020304050607ff", Sent: time.Unix(0, 5_000), Ended: time.Unix(0, 6_000), Kind: "INSERT",
			Table: "analytics.orders", Rows: ptr(int64(7)), Failed: true, Position: 3, BeforeCodeStart: true}}}
}

func used() []*metricspb.Metric {
	return []*metricspb.Metric{
		{Name: nodetelemetry.MetricContainerMemoryWorkingSet, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: 2_000, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 100}}}}}},
		{Name: nodetelemetry.MetricMemoryPeak, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: 2_000, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 120}}}}}},
		{Name: nodetelemetry.MetricContainerCPUTime, Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: 2_000, Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: 0.75}}}}}},
	}
}

func usedTells() telemetry.Request {
	return telemetry.Request{Kind: telemetry.KindMetrics, Usage: telemetry.Usage{
		WorkingSet: &telemetry.Reading[int64]{Value: 100, At: time.Unix(0, 2_000)},
		MemoryPeak: &telemetry.Reading[int64]{Value: 120, At: time.Unix(0, 2_000)},
		CPUTime:    &telemetry.Reading[time.Duration]{Value: 750 * time.Millisecond, At: time.Unix(0, 2_000)},
	}}
}

func TestEveryNameTheListSendsToTheWorkerIsRead(t *testing.T) {
	runtime, query := sent()

	assert.Equal(t, tells(), told(t, nodetelemetry.PortTracesPath, trace(runtime, query)))
	assert.Equal(t, usedTells(), told(t, nodetelemetry.PortMetricsPath, measured(used()...)))
}

// The telemetry process can be older or newer than the worker, so it can send
// a name the worker does not know.
func TestANameTheListDoesNotSendToTheWorkerIsDropped(t *testing.T) {
	runtime, query := sent()
	later := []*commonpb.KeyValue{text("db.query.text", "select secret from people"), text("continuo.of.a.later.version", "x"), {Key: "continuo.empty"}}
	runtime.Attributes = append(runtime.Attributes, later...)
	runtime.Events = append(runtime.Events, &tracepb.Span_Event{Name: "exception", TimeUnixNano: 1, Attributes: later})
	runtime.Events[1].Attributes = append(runtime.Events[1].Attributes, later...)
	query.Attributes = append(query.Attributes, later...)
	stage := &tracepb.Span{Name: "of a later version", Attributes: later}
	metrics := append(used(), &metricspb.Metric{Name: "container.threads", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
		DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 8}}}}}})

	assert.Equal(t, tells(), told(t, nodetelemetry.PortTracesPath, trace(stage, runtime, query)))
	assert.Equal(t, usedTells(), told(t, nodetelemetry.PortMetricsPath, measured(metrics...)))
}

// A number that is not there is missing to the worker, and so is one that no
// telemetry process can mean.
func TestANumberThatIsNotThereIsMissing(t *testing.T) {
	id := []byte("\x01\x02\x03\x04\x05\x06\x07\xff")
	bare := telemetry.Request{Kind: telemetry.KindTraces, Runtime: &telemetry.Runtime{}, Queries: []telemetry.Query{{ID: "01020304050607ff", Kind: "OTHER"}}}
	assert.Equal(t, bare, told(t, nodetelemetry.PortTracesPath, trace(&tracepb.Span{Name: nodetelemetry.SpanRuntime},
		&tracepb.Span{SpanId: id, Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "")}})))

	assert.Equal(t, bare, told(t, nodetelemetry.PortTracesPath, trace(
		&tracepb.Span{Name: nodetelemetry.SpanRuntime, StartTimeUnixNano: math.MaxUint64, Attributes: []*commonpb.KeyValue{
			text(nodetelemetry.AttrWarehouseTime, "2 seconds"), double(nodetelemetry.AttrRuntimeStartTime, math.NaN()),
			double(nodetelemetry.AttrRuntimeWorkTime, -1), text(nodetelemetry.AttrNodeRuntime, "ruby"),
			double(nodetelemetry.AttrMachineClockOffset, math.Inf(1)), text(nodetelemetry.AttrLastSend, "yes"), whole(nodetelemetry.AttrWholeQueryList, 1)},
			Events: []*tracepb.Span_Event{{Name: nodetelemetry.EventNodeCodeStart}}},
		&tracepb.Span{SpanId: id, Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "SELECT 1"), whole(nodetelemetry.AttrDBCollectionName, 1),
			whole(nodetelemetry.AttrDBResponseReturnedRows, -1), whole(nodetelemetry.AttrQueryPosition, -4)}})))

	none := &metricspb.NumberDataPoint{TimeUnixNano: 1}
	assert.Equal(t, telemetry.Request{Kind: telemetry.KindMetrics}, told(t, nodetelemetry.PortMetricsPath, measured(
		&metricspb.Metric{Name: nodetelemetry.MetricContainerCPUTime},
		&metricspb.Metric{Name: nodetelemetry.MetricContainerMemoryWorkingSet, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{}}},
		&metricspb.Metric{Name: nodetelemetry.MetricMemoryPeak, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{none}}}},
	)))
}

// A send has no more query spans than the list's limit, so a pod cannot make
// the worker keep more.
func TestQuerySpansPastTheLimitAreDropped(t *testing.T) {
	var spans []*tracepb.Span
	for i := range int64(302) {
		spans = append(spans, &tracepb.Span{SpanId: fmt.Appendf(nil, "q%07d", i),
			Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "SELECT"), whole(nodetelemetry.AttrQueryPosition, i+1)}})
	}

	queries := told(t, nodetelemetry.PortTracesPath, trace(spans...)).Queries

	require.Len(t, queries, 300)
	assert.Equal(t, int64(300), queries[299].Position)
}

// The worker keeps what a request tells for as long as the attempt runs, so a
// broken telemetry process cannot make it keep much: a query without a span ID of
// OpenTelemetry's 8 bytes, which could be any other query too, is dropped, and a
// table's name longer than the list's 1 KiB is missing.
func TestAQueryHasAnIDAndATableOfABoundedSize(t *testing.T) {
	query := func(id, table string) *tracepb.Span {
		return &tracepb.Span{SpanId: []byte(id), Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "INSERT"), text(nodetelemetry.AttrDBCollectionName, table)}}
	}
	longest := strings.Repeat("t", 1024)

	got := told(t, nodetelemetry.PortTracesPath, trace(query("", "a"), query("7 bytes", "b"), query("9 bytes..", "c"), query(strings.Repeat("x", 1000), "d"),
		query("8 bytes.", longest), query("8 bytes:", longest+"t")))

	tables := map[string]int{}
	for _, q := range got.Queries {
		tables[q.ID] = len(q.Table)
	}
	assert.Equal(t, map[string]int{"382062797465732e": 1024, "382062797465733a": 0}, tables, "the length of each query's table")
}

// A node's code can name a table as it likes. continuo stores the names, and its
// database cannot hold every control character, so a name with one is missing.
func TestATablesNameWithAControlCharacterIsMissing(t *testing.T) {
	query := func(id, table string) *tracepb.Span {
		return &tracepb.Span{SpanId: []byte(id), Attributes: []*commonpb.KeyValue{text(nodetelemetry.AttrDBOperationName, "INSERT"), text(nodetelemetry.AttrDBCollectionName, table)}}
	}

	got := told(t, nodetelemetry.PortTracesPath, trace(query("8 bytes.", "analytics.or\x00ders"), query("8 bytes:", "analytics.\"ord\ners\""),
		query("8 bytes;", "analytics.\"Bestellungen f\u00fcr M\u00fcnchen\"")))

	var tables []string
	for _, q := range got.Queries {
		tables = append(tables, q.Table)
	}
	assert.Equal(t, []string{"", "", "analytics.\"Bestellungen f\u00fcr M\u00fcnchen\""}, tables)
}

// A runtime span has one event of totals for each kind. A telemetry process of
// a later version can know kinds the worker counts as OTHER, so several events
// can be of one kind to the worker, which adds them up.
func TestThereIsOneTotalForEachKind(t *testing.T) {
	totals := func(kind string, count int64, seconds float64, more ...*commonpb.KeyValue) *tracepb.Span_Event {
		return &tracepb.Span_Event{Name: nodetelemetry.EventQueryTotals, Attributes: append(more,
			text(nodetelemetry.AttrDBOperationName, kind), whole(nodetelemetry.AttrQueryCount, count), double(nodetelemetry.AttrQueryTime, seconds))}
	}

	got := told(t, nodetelemetry.PortTracesPath, trace(&tracepb.Span{Name: nodetelemetry.SpanRuntime, Events: []*tracepb.Span_Event{
		totals("SELECT", 2, 1), totals("A_LATER_KIND", 1, 0.5, whole(nodetelemetry.AttrQueryRows, 5)),
		totals("OTHER", 3, 2), totals("ANOTHER_LATER_KIND", 1, 0.25, whole(nodetelemetry.AttrQueryRows, 6)),
		totals("SHOW", math.MaxInt64, 9e9), totals("SHOW", 1, 9e9),
	}}))

	assert.Equal(t, []model.QueryTotals{
		{Kind: "SELECT", Count: 2, Time: time.Second},
		{Kind: "OTHER", Count: 5, Time: 2750 * time.Millisecond, Rows: ptr(int64(11))},
		{Kind: "SHOW", Count: math.MaxInt64, Time: math.MaxInt64},
	}, got.Runtime.Totals)
}

// A name added to the span list for the worker is one the worker reads: without
// any of them, the send of sent and used tells something else.
func TestTheWorkerReadsEveryNameOfTheSpanListThatIsForIt(t *testing.T) {
	raw, err := os.ReadFile("../../../pkg/nodetelemetry/spans.yaml")
	require.NoError(t, err)
	var list struct {
		Spans []struct {
			Name string
			To   []string
		}
		Attributes []struct {
			Name string
			To   map[string][]string
		}
		Events  []struct{ Name string }
		Metrics []struct{ Name string }
	}
	require.NoError(t, yaml.Unmarshal(raw, &list))

	without := func(name, on string) telemetry.Request {
		runtime, query := sent()
		drop := func(attributes *[]*commonpb.KeyValue) {
			*attributes = slices.DeleteFunc(*attributes, func(a *commonpb.KeyValue) bool { return a.GetKey() == name })
		}
		switch on {
		case "query":
			drop(&query.Attributes)
		case nodetelemetry.SpanRuntime:
			drop(&runtime.Attributes)
		case "event":
			runtime.Events = slices.DeleteFunc(runtime.Events, func(e *tracepb.Span_Event) bool { return e.GetName() == name })
		default:
			for _, e := range runtime.Events {
				if e.GetName() == on {
					drop(&e.Attributes)
				}
			}
		}
		return told(t, nodetelemetry.PortTracesPath, trace(runtime, query))
	}
	checked := 0
	for _, a := range list.Attributes {
		for _, on := range a.To["worker"] {
			assert.NotEqual(t, tells(), without(a.Name, on), "%s on %s", a.Name, on)
			checked++
		}
	}
	for _, e := range list.Events {
		assert.NotEqual(t, tells(), without(e.Name, "event"), e.Name)
		checked++
	}
	for _, m := range list.Metrics {
		metrics := slices.DeleteFunc(used(), func(have *metricspb.Metric) bool { return have.GetName() == m.Name })
		assert.NotEqual(t, usedTells(), told(t, nodetelemetry.PortMetricsPath, measured(metrics...)), m.Name)
		checked++
	}
	var spans []string
	for _, s := range list.Spans {
		if slices.Contains(s.To, "worker") {
			spans = append(spans, s.Name)
		}
	}
	assert.Equal(t, []string{nodetelemetry.SpanRuntime, "query"}, spans)
	assert.Equal(t, 25, checked, "the names of the list that go to the worker, counted once for each span or event they are on")
}
