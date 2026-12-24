package telemetryport_test

import (
	"bytes"
	"context"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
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

// taker takes every request and keeps what the port read of it. No contract test
// holds it to the real telemetrysends.Service: that keeps nothing of a request, so
// no test can ask it what the port read.
type taker struct{ took []telemetry.Request }

func (k *taker) Take(_ context.Context, _ string, read func() (telemetry.Request, *telemetry.Refusal)) *telemetry.Refusal {
	request, refusal := read()
	if refusal == nil {
		k.took = append(k.took, request)
	}
	return refusal
}

// told is what the port reads from message, posted to path.
func told(t *testing.T, path string, message proto.Message) telemetry.Request {
	t.Helper()
	body, err := proto.Marshal(message)
	require.NoError(t, err)
	return toldBy(t, path, body)
}

func toldBy(t *testing.T, path string, body []byte) telemetry.Request {
	t.Helper()
	k := &taker{}
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	request.Header.Set("Content-Type", nodetelemetry.PortContentType)
	answer := httptest.NewRecorder()
	telemetryport.Handler(k, slog.New(slog.DiscardHandler)).ServeHTTP(answer, request)
	require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
	require.Len(t, k.took, 1)
	return k.took[0]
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

	metrics := toldBy(t, "/v1/metrics", recorded("last-send-metrics.binpb"))
	traces := toldBy(t, "/v1/traces", recorded("last-send-traces.binpb"))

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
	runtime := &tracepb.Span{Name: "runtime", SpanId: []byte("runtime!"), StartTimeUnixNano: 1_000, EndTimeUnixNano: 9_000,
		Attributes: []*commonpb.KeyValue{
			double("continuo.warehouse.time", 1.5), double("continuo.runtime_start.time", 0.25), double("continuo.runtime_work.time", 2),
			text("continuo.node.runtime", "dbt"), double("continuo.machine.clock_offset", -0.5), boolean("continuo.last_send", true)},
		Events: []*tracepb.Span_Event{
			{Name: "continuo.node.code_start", TimeUnixNano: 4_000},
			{Name: "continuo.query.totals", TimeUnixNano: 9_000, Attributes: []*commonpb.KeyValue{text("db.operation.name", "SELECT"),
				whole("continuo.query.count", 12), double("continuo.query.time", 1.25), whole("continuo.query.rows", 340)}},
		}}
	query := &tracepb.Span{Name: "INSERT analytics.orders", Kind: tracepb.Span_SPAN_KIND_CLIENT, SpanId: []byte("\x01\x02\x03\x04\x05\x06\x07\xff"),
		ParentSpanId: []byte("runtime!"), StartTimeUnixNano: 5_000, EndTimeUnixNano: 6_000,
		Attributes: []*commonpb.KeyValue{text("db.operation.name", "INSERT"), text("db.collection.name", "analytics.orders"),
			whole("db.response.returned_rows", 7), text("error.type", "_OTHER"), whole("continuo.query.position", 3),
			boolean("continuo.query.before_code_start", true)}}
	return runtime, query
}

func tells() telemetry.Request {
	return telemetry.Request{Kind: telemetry.KindTraces,
		Runtime: &telemetry.Runtime{Started: time.Unix(0, 1_000), Ended: time.Unix(0, 9_000), LastSend: true, ClockOffset: ptr(-500 * time.Millisecond),
			Program: model.NodeRuntimeDbt, CodeStarted: ptr(time.Unix(0, 4_000)), WarehouseTime: ptr(1500 * time.Millisecond),
			StartTime: ptr(250 * time.Millisecond), WorkTime: ptr(2 * time.Second),
			Totals: []telemetry.QueryTotals{{Kind: "SELECT", Count: 12, Time: 1250 * time.Millisecond, Rows: ptr(int64(340))}}},
		Queries: []telemetry.Query{{ID: "01020304050607ff", Sent: time.Unix(0, 5_000), Ended: time.Unix(0, 6_000), Kind: "INSERT",
			Table: "analytics.orders", Rows: ptr(int64(7)), Failed: true, Position: 3, BeforeCodeStart: true}}}
}

func used() []*metricspb.Metric {
	return []*metricspb.Metric{
		{Name: "container.memory.working_set", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: 2_000, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 100}}}}}},
		{Name: "continuo.memory.peak", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
			{TimeUnixNano: 2_000, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 120}}}}}},
		{Name: "container.cpu.time", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{DataPoints: []*metricspb.NumberDataPoint{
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

	assert.Equal(t, tells(), told(t, "/v1/traces", trace(runtime, query)))
	assert.Equal(t, usedTells(), told(t, "/v1/metrics", measured(used()...)))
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

	assert.Equal(t, tells(), told(t, "/v1/traces", trace(stage, runtime, query)))
	assert.Equal(t, usedTells(), told(t, "/v1/metrics", measured(metrics...)))
}

// A number that is not there is missing to the worker, and so is one that no
// telemetry process can mean.
func TestANumberThatIsNotThereIsMissing(t *testing.T) {
	bare := telemetry.Request{Kind: telemetry.KindTraces, Runtime: &telemetry.Runtime{}, Queries: []telemetry.Query{{Kind: "OTHER"}}}
	assert.Equal(t, bare, told(t, "/v1/traces", trace(&tracepb.Span{Name: "runtime"},
		&tracepb.Span{Attributes: []*commonpb.KeyValue{text("db.operation.name", "")}})))

	assert.Equal(t, bare, told(t, "/v1/traces", trace(
		&tracepb.Span{Name: "runtime", StartTimeUnixNano: math.MaxUint64, Attributes: []*commonpb.KeyValue{
			text("continuo.warehouse.time", "2 seconds"), double("continuo.runtime_start.time", math.NaN()),
			double("continuo.runtime_work.time", -1), text("continuo.node.runtime", "ruby"),
			double("continuo.machine.clock_offset", math.Inf(1)), text("continuo.last_send", "yes")},
			Events: []*tracepb.Span_Event{{Name: "continuo.node.code_start"}}},
		&tracepb.Span{Attributes: []*commonpb.KeyValue{text("db.operation.name", "SELECT 1"), whole("db.collection.name", 1),
			whole("db.response.returned_rows", -1), whole("continuo.query.position", -4)}})))

	none := &metricspb.NumberDataPoint{TimeUnixNano: 1}
	assert.Equal(t, telemetry.Request{Kind: telemetry.KindMetrics}, told(t, "/v1/metrics", measured(
		&metricspb.Metric{Name: "container.cpu.time"},
		&metricspb.Metric{Name: "container.memory.working_set", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{}}},
		&metricspb.Metric{Name: "continuo.memory.peak", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{none}}}},
	)))
}

// A send has no more query spans than the list's limit, so a pod cannot make
// the worker keep more.
func TestQuerySpansPastTheLimitAreDropped(t *testing.T) {
	var spans []*tracepb.Span
	for i := range int64(302) {
		spans = append(spans, &tracepb.Span{Attributes: []*commonpb.KeyValue{text("db.operation.name", "SELECT"), whole("continuo.query.position", i+1)}})
	}

	queries := told(t, "/v1/traces", trace(spans...)).Queries

	require.Len(t, queries, 300)
	assert.Equal(t, int64(300), queries[299].Position)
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
		case "runtime":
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
		return told(t, "/v1/traces", trace(runtime, query))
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
		assert.NotEqual(t, usedTells(), told(t, "/v1/metrics", measured(metrics...)), m.Name)
		checked++
	}
	var spans []string
	for _, s := range list.Spans {
		if slices.Contains(s.To, "worker") {
			spans = append(spans, s.Name)
		}
	}
	assert.Equal(t, []string{"runtime", "query"}, spans)
	assert.Equal(t, 21, checked, "the names of the list that go to the worker, counted once for each span or event they are on")
}
