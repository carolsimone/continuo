package telemetry

import (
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
	started time.Time
	// traceID and spanID are the same in every send, so the worker counts the
	// runtime span once.
	traceID, spanID []byte
	// peak is the highest working set read so far.
	peak int64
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

// spans is the message with the runtime span. The span ends at exited, when
// the node's command ended, which makes it the last send's. While the command
// runs, exited is zero and the span ends at now. workerClock is the reading of
// the worker's clock, which the span tells once there is one.
func (a *attempt) spans(now, exited time.Time, workerClock *clockoffset.Estimate) *tracepb.TracesData {
	last, end := !exited.IsZero(), now
	if last {
		end = exited
	}
	attributes := []*commonpb.KeyValue{{
		Key: nodetelemetry.AttrLastSend, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: last}},
	}}
	if offset, known := workerClock.Offset(); known {
		attributes = append(attributes, &commonpb.KeyValue{
			Key: nodetelemetry.AttrMachineClockOffset, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: offset.Seconds()}},
		})
	}
	return &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{
		TraceId: a.traceID, SpanId: a.spanID, Name: nodetelemetry.SpanRuntime, Kind: tracepb.Span_SPAN_KIND_INTERNAL,
		StartTimeUnixNano: nanos(a.started), EndTimeUnixNano: nanos(end), Attributes: attributes,
	}}}}}}}
}

// nanos is t in nanoseconds since 1970-01-01 UTC, as OpenTelemetry writes a
// time.
func nanos(t time.Time) uint64 { return uint64(t.UnixNano()) } //nolint:gosec // G115: no time of an attempt lies before 1970
