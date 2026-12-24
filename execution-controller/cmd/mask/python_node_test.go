package main

import (
	"cmp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// spansFile is the file the Python runtime writes into the telemetry folder.
const spansFile = "python-runtime-spans.jsonl"

// pythonNode is a node whose runtime is the Python runtime. The test writes the
// runtime's spans.
type pythonNode struct {
	*runtimeNode
	// spans are the ones the file does not have yet.
	spans []*tracepb.Span
}

// startPython starts a Python node. Its file is there and empty, since the
// runtime creates it before it sends a query. change can alter the worker's port.
func startPython(t testing.TB, change ...func(*telemetryPort)) *pythonNode {
	t.Helper()
	n := &pythonNode{runtimeNode: startNode(t, spansFile, change...)}
	n.append(nil)
	return n
}

// codeStart has the runtime mark at at that the node's code starts.
func (n *pythonNode) codeStart(at time.Duration) {
	n.add(&tracepb.Span{Name: "node code starts", Kind: tracepb.Span_SPAN_KIND_INTERNAL, StartTimeUnixNano: n.nanos(at), EndTimeUnixNano: n.nanos(at)})
}

// query has the runtime write down a query that it sent at at and that took
// that long. name is the query's kind, with its table when the runtime knows it.
// change can alter the span.
func (n *pythonNode) query(name string, at, took time.Duration, change ...func(*tracepb.Span)) {
	n.add(querySpan(name, n.nanos(at), n.nanos(at+took), change...))
}

func (n *pythonNode) add(span *tracepb.Span) {
	n.spans = append(n.spans, span)
	n.until = max(n.until, timeOf(span.GetEndTimeUnixNano()).Sub(n.started))
}

// nanos is the time at as a span gives it.
func (n *pythonNode) nanos(at time.Duration) uint64 { return uint64(n.started.Add(at).UnixNano()) } //nolint:gosec // G115: the time of a test

// write writes the spans into the file, once the last one has ended.
func (n *pythonNode) write() {
	n.pod.t.Helper()
	n.appendInTime(n.lines())
}

// lines are the lines of the file for the spans. The runtime writes each span
// when it ends.
func (n *pythonNode) lines() []byte {
	n.pod.t.Helper()
	slices.SortStableFunc(n.spans, func(a, b *tracepb.Span) int { return cmp.Compare(a.GetEndTimeUnixNano(), b.GetEndTimeUnixNano()) })
	var text []byte
	for _, span := range n.spans {
		text = append(text, spanLine(n.pod.t, span)...)
	}
	n.spans = nil
	return text
}

// end writes what is left, ends the node's command, and returns the last send.
func (n *pythonNode) end() *sent {
	n.pod.t.Helper()
	n.write()
	return n.exit()
}

// querySpan is the span the Python runtime writes for a query that waited from
// sent to ended. name is the query's kind, with its table when the runtime knows
// it.
func querySpan(name string, sent, ended uint64, change ...func(*tracepb.Span)) *tracepb.Span {
	kind, table, _ := strings.Cut(name, " ")
	span := &tracepb.Span{
		Name: name, Kind: tracepb.Span_SPAN_KIND_CLIENT, StartTimeUnixNano: sent, EndTimeUnixNano: ended,
		Attributes: []*commonpb.KeyValue{textAttribute(nodetelemetry.AttrDBSystemName, "postgresql"), textAttribute(nodetelemetry.AttrDBOperationName, kind)},
	}
	if table != "" {
		span.Attributes = append(span.Attributes, textAttribute(nodetelemetry.AttrDBCollectionName, table))
	}
	for _, c := range change {
		c(span)
	}
	return span
}

// rows makes a query's span tell the rows the warehouse reported.
func rows(n int64) func(*tracepb.Span) {
	return func(span *tracepb.Span) {
		span.Attributes = append(span.Attributes, &commonpb.KeyValue{Key: nodetelemetry.AttrDBResponseReturnedRows, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: n}}})
	}
}

// failed makes a query's span tell that the query failed.
func failed(span *tracepb.Span) {
	span.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR}
}

// worked makes a query's span tell that the query did not fail. The runtime's own
// spans leave that open.
func worked(span *tracepb.Span) {
	span.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_OK}
}

func textAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

// spanLine is a line of the file that holds spans: OpenTelemetry's JSON, in which
// each line names who wrote it. The runtime writes one span on each line.
func spanLine(t testing.TB, spans ...*tracepb.Span) []byte {
	t.Helper()
	line, err := protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(&tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{
		Resource:   &resourcepb.Resource{Attributes: []*commonpb.KeyValue{textAttribute(nodetelemetry.AttrServiceName, "continuo-python-runtime")}},
		ScopeSpans: []*tracepb.ScopeSpans{{Scope: &commonpb.InstrumentationScope{Name: "continuo_python_runtime.query_spans"}, Spans: spans}},
	}}})
	require.NoError(t, err)
	return append(line, '\n')
}
