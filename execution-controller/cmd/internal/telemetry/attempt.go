package telemetry

import (
	"maps"
	"slices"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/execution-controller/cmd/internal/cgroup"
	"github.com/carolsimone/continuo/pkg/clockoffset"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// attempt is what the telemetry process knows of the attempt, as
// OpenTelemetry.
type attempt struct {
	// started is when mask started.
	started time.Time
	// traceID and spanID are the same in every send, so the worker counts the
	// runtime span once.
	traceID, spanID []byte
	// peak is the highest working set read so far.
	peak int64
	// breakdown is what the runtime's own files tell.
	breakdown breakdown
}

// metrics is the message with the numbers of the container, read at at.
func (a *attempt) metrics(usage cgroup.Usage, at time.Time) *metricspb.MetricsData {
	a.peak = max(a.peak, usage.WorkingSet)
	bytes := func(n int64) []*metricspb.NumberDataPoint {
		return []*metricspb.NumberDataPoint{{StartTimeUnixNano: nanos(a.started), TimeUnixNano: nanos(at), Value: &metricspb.NumberDataPoint_AsInt{AsInt: n}}}
	}
	return &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{
		{Name: nodetelemetry.MetricContainerMemoryWorkingSet, Unit: "By", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			DataPoints:             bytes(usage.WorkingSet),
		}}},
		{Name: nodetelemetry.MetricMemoryPeak, Unit: "By", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: bytes(a.peak)}}},
		{Name: nodetelemetry.MetricContainerCPUTime, Unit: "s", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_CUMULATIVE,
			IsMonotonic:            true,
			DataPoints: []*metricspb.NumberDataPoint{{
				StartTimeUnixNano: nanos(a.started), TimeUnixNano: nanos(at),
				Value: &metricspb.NumberDataPoint_AsDouble{AsDouble: usage.CPUTime.Seconds()},
			}},
		}}},
	}}}}}}
}

// spans is the message with the runtime span and, under it, a span for each
// query that ended: every one of the attempt with wholeList, and otherwise the ones
// the worker has not taken yet. Of more queries than a send can have, both have the
// slowest. The runtime span ends at exited, when the node's command ended, which makes
// the message the last send's. While the command runs, exited is zero and the span
// ends at now. workerClock is the reading of the worker's clock, which the span tells
// once there is one.
func (a *attempt) spans(now, exited time.Time, wholeList bool, workerClock *clockoffset.Estimate) *tracepb.TracesData {
	last, end := !exited.IsZero(), now
	if last {
		end = exited
	}
	runtime := &tracepb.Span{
		TraceId: a.traceID, SpanId: a.spanID, Name: nodetelemetry.SpanRuntime, Kind: tracepb.Span_SPAN_KIND_INTERNAL,
		StartTimeUnixNano: nanos(a.started), EndTimeUnixNano: nanos(end),
		Attributes: []*commonpb.KeyValue{boolean(nodetelemetry.AttrLastSend, last)},
	}
	if offset, known := workerClock.Offset(); known {
		runtime.Attributes = append(runtime.Attributes, seconds(nodetelemetry.AttrMachineClockOffset, offset))
	}
	spans := []*tracepb.Span{runtime}
	if a.breakdown.runtime != "" {
		a.addBreakdown(runtime, now, end)
		runtime.Attributes = append(runtime.Attributes, boolean(nodetelemetry.AttrWholeQueryList, wholeList))
		ended := a.breakdown.unsent
		if wholeList {
			ended = a.breakdown.slowest
		}
		for _, q := range ended.forSend() {
			spans = append(spans, a.querySpan(q))
		}
	}
	return &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}}}}}
}

// addBreakdown adds to the runtime span, which ends at end, how its time splits
// up, when the node's code started, the query that has waited longest for its
// answer, and the totals of the queries that ended at now.
func (a *attempt) addBreakdown(runtime *tracepb.Span, now, end time.Time) {
	b := &a.breakdown
	start, warehouse, work := b.split(end.Sub(a.started))
	runtime.Attributes = append(runtime.Attributes,
		text(nodetelemetry.AttrNodeRuntime, b.runtime),
		seconds(nodetelemetry.AttrRuntimeStartTime, start),
		seconds(nodetelemetry.AttrWarehouseTime, warehouse),
	)
	if b.codeStarted {
		runtime.Attributes = append(runtime.Attributes, seconds(nodetelemetry.AttrRuntimeWorkTime, work))
		runtime.Events = append(runtime.Events, &tracepb.Span_Event{Name: nodetelemetry.EventNodeCodeStart, TimeUnixNano: nanos(a.started.Add(b.codeStart))})
	}
	if q := b.longestWaiting(); q != nil {
		runtime.Events = append(runtime.Events, &tracepb.Span_Event{Name: nodetelemetry.EventQueryWaiting, TimeUnixNano: nanos(a.started.Add(q.sent)), Attributes: []*commonpb.KeyValue{
			text(nodetelemetry.AttrDBOperationName, q.kind),
			integer(nodetelemetry.AttrQueryPosition, q.position),
		}})
	}
	for _, kind := range slices.Sorted(maps.Keys(b.totals)) {
		t := b.totals[kind]
		attributes := []*commonpb.KeyValue{
			text(nodetelemetry.AttrDBOperationName, kind),
			integer(nodetelemetry.AttrQueryCount, t.count),
			seconds(nodetelemetry.AttrQueryTime, t.time),
		}
		if t.rows != nil {
			attributes = append(attributes, integer(nodetelemetry.AttrQueryRows, *t.rows))
		}
		runtime.Events = append(runtime.Events, &tracepb.Span_Event{Name: nodetelemetry.EventQueryTotals, TimeUnixNano: nanos(now), Attributes: attributes})
	}
}

// querySpan is the span of the query q.
func (a *attempt) querySpan(q *query) *tracepb.Span {
	b := &a.breakdown
	span := &tracepb.Span{
		TraceId: a.traceID, SpanId: q.spanID, ParentSpanId: a.spanID, Name: q.kind, Kind: tracepb.Span_SPAN_KIND_CLIENT,
		StartTimeUnixNano: nanos(a.started.Add(q.sent)), EndTimeUnixNano: nanos(a.started.Add(q.ended)),
		Attributes: []*commonpb.KeyValue{
			text(nodetelemetry.AttrDBOperationName, q.kind),
			integer(nodetelemetry.AttrQueryPosition, q.position),
			boolean(nodetelemetry.AttrQueryBeforeCodeStart, !b.codeStarted || q.sent < b.codeStart),
		},
	}
	if q.table != "" {
		span.Name += " " + q.table
		span.Attributes = append(span.Attributes, text(nodetelemetry.AttrDBCollectionName, q.table))
	}
	if q.rows != nil {
		span.Attributes = append(span.Attributes, integer(nodetelemetry.AttrDBResponseReturnedRows, *q.rows))
	}
	if q.failed {
		span.Attributes = append(span.Attributes, text(nodetelemetry.AttrErrorType, nodetelemetry.ErrorTypeOther))
		span.Status = &tracepb.Status{Code: tracepb.Status_STATUS_CODE_ERROR}
	}
	return span
}

// The attributes of a span or an event, by the type of their value.
func text(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}}}
}

func integer(key string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: value}}}
}

func boolean(key string, value bool) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: value}}}
}

func seconds(key string, value time.Duration) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: value.Seconds()}}}
}

// nanos is t in nanoseconds since 1970-01-01 UTC, as OpenTelemetry writes a
// time.
func nanos(t time.Time) uint64 { return uint64(t.UnixNano()) } //nolint:gosec // G115: no time of an attempt lies before 1970
