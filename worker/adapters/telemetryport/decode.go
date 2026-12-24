package telemetryport

import (
	"encoding/hex"
	"math"
	"slices"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
)

// The two decoders read what the span list sends to the worker, by its names,
// and drop everything else, since the sender can come from another version of
// continuo. A value of another type than the list's, or one no telemetry
// process can mean, such as a time before the attempt or a negative number of
// rows, is missing.

// metricsOf reads the body of a request to the metrics path.
func metricsOf(body []byte) (telemetry.Request, error) {
	var data metricspb.MetricsData
	if err := unmarshal(body, &data); err != nil {
		return telemetry.Request{}, err
	}
	out := telemetry.Request{Kind: telemetry.KindMetrics}
	for _, resource := range data.GetResourceMetrics() {
		for _, scope := range resource.GetScopeMetrics() {
			for _, metric := range scope.GetMetrics() {
				points := slices.Concat(metric.GetSum().GetDataPoints(), metric.GetGauge().GetDataPoints())
				if len(points) == 0 {
					continue
				}
				point := points[len(points)-1]
				switch metric.GetName() {
				case nodetelemetry.MetricContainerMemoryWorkingSet:
					out.Usage.WorkingSet = bytesOf(point)
				case nodetelemetry.MetricMemoryPeak:
					out.Usage.MemoryPeak = bytesOf(point)
				case nodetelemetry.MetricContainerCPUTime:
					if v, ok := point.GetValue().(*metricspb.NumberDataPoint_AsDouble); ok {
						if used := seconds(v.AsDouble); used != nil && *used >= 0 {
							out.Usage.CPUTime = &telemetry.Reading[time.Duration]{Value: *used, At: timeOf(point.GetTimeUnixNano())}
						}
					}
				}
			}
		}
	}
	return out, nil
}

func bytesOf(point *metricspb.NumberDataPoint) *telemetry.Reading[int64] {
	v, ok := point.GetValue().(*metricspb.NumberDataPoint_AsInt)
	if !ok || v.AsInt < 0 {
		return nil
	}
	return &telemetry.Reading[int64]{Value: v.AsInt, At: timeOf(point.GetTimeUnixNano())}
}

// tracesOf reads the body of a request to the traces path. A query span has no
// name of its own, so it is one that tells a query's kind, which every query
// span does. Of more query spans than the list's limit, the first ones count.
func tracesOf(body []byte) (telemetry.Request, error) {
	var data tracepb.TracesData
	if err := unmarshal(body, &data); err != nil {
		return telemetry.Request{}, err
	}
	out := telemetry.Request{Kind: telemetry.KindTraces}
	for _, resource := range data.GetResourceSpans() {
		for _, scope := range resource.GetScopeSpans() {
			for _, span := range scope.GetSpans() {
				if span.GetName() == nodetelemetry.SpanRuntime {
					out.Runtime = runtimeOf(span)
				} else if query, ok := queryOf(span); ok && len(out.Queries) < nodetelemetry.PortQueryLimit {
					out.Queries = append(out.Queries, query)
				}
			}
		}
	}
	return out, nil
}

func runtimeOf(span *tracepb.Span) *telemetry.Runtime {
	out := &telemetry.Runtime{Started: timeOf(span.GetStartTimeUnixNano()), Ended: timeOf(span.GetEndTimeUnixNano())}
	for _, a := range span.GetAttributes() {
		switch a.GetKey() {
		case nodetelemetry.AttrLastSend:
			out.LastSend = a.GetValue().GetBoolValue()
		case nodetelemetry.AttrMachineClockOffset:
			out.ClockOffset = secondsOf(a)
		case nodetelemetry.AttrNodeRuntime:
			if program := a.GetValue().GetStringValue(); slices.Contains(nodetelemetry.NodeRuntimeValues, program) {
				out.Program = model.NodeRuntime(program)
			}
		case nodetelemetry.AttrWarehouseTime:
			out.WarehouseTime = lengthOf(a)
		case nodetelemetry.AttrRuntimeStartTime:
			out.StartTime = lengthOf(a)
		case nodetelemetry.AttrRuntimeWorkTime:
			out.WorkTime = lengthOf(a)
		}
	}
	for _, event := range span.GetEvents() {
		switch event.GetName() {
		case nodetelemetry.EventNodeCodeStart:
			if at := timeOf(event.GetTimeUnixNano()); !at.IsZero() {
				out.CodeStarted = &at
			}
		case nodetelemetry.EventQueryTotals:
			out.Totals = append(out.Totals, totalsOf(event))
		}
	}
	return out
}

func totalsOf(event *tracepb.Span_Event) telemetry.QueryTotals {
	out := telemetry.QueryTotals{Kind: nodetelemetry.DBOperationNameOther}
	for _, a := range event.GetAttributes() {
		switch a.GetKey() {
		case nodetelemetry.AttrDBOperationName:
			out.Kind = kindOf(a)
		case nodetelemetry.AttrQueryCount:
			if n := countOf(a); n != nil {
				out.Count = *n
			}
		case nodetelemetry.AttrQueryTime:
			if d := lengthOf(a); d != nil {
				out.Time = *d
			}
		case nodetelemetry.AttrQueryRows:
			out.Rows = countOf(a)
		}
	}
	return out
}

// queryOf reads a query span, and false when span is none.
func queryOf(span *tracepb.Span) (telemetry.Query, bool) {
	out := telemetry.Query{ID: hex.EncodeToString(span.GetSpanId()), Sent: timeOf(span.GetStartTimeUnixNano()), Ended: timeOf(span.GetEndTimeUnixNano())}
	isQuery := false
	for _, a := range span.GetAttributes() {
		switch a.GetKey() {
		case nodetelemetry.AttrDBOperationName:
			isQuery, out.Kind = true, kindOf(a)
		case nodetelemetry.AttrDBCollectionName:
			out.Table = a.GetValue().GetStringValue()
		case nodetelemetry.AttrDBResponseReturnedRows:
			out.Rows = countOf(a)
		case nodetelemetry.AttrErrorType:
			out.Failed = true
		case nodetelemetry.AttrQueryPosition:
			if n := countOf(a); n != nil {
				out.Position = *n
			}
		case nodetelemetry.AttrQueryBeforeCodeStart:
			out.BeforeCodeStart = a.GetValue().GetBoolValue()
		}
	}
	return out, isQuery
}

// unmarshal reads body into message and keeps nothing message has no field for.
func unmarshal(body []byte, message proto.Message) error {
	return proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal(body, message)
}

// kindOf is the kind of query a names, OTHER for one the list does not have.
func kindOf(a *commonpb.KeyValue) string {
	if kind := a.GetValue().GetStringValue(); slices.Contains(nodetelemetry.DBOperationNameValues, kind) {
		return kind
	}
	return nodetelemetry.DBOperationNameOther
}

// countOf is the whole number a holds, nil when it holds none or a negative one.
func countOf(a *commonpb.KeyValue) *int64 {
	v, ok := a.GetValue().GetValue().(*commonpb.AnyValue_IntValue)
	if !ok || v.IntValue < 0 {
		return nil
	}
	return &v.IntValue
}

// lengthOf is the length of time a holds in seconds, nil when it holds none.
func lengthOf(a *commonpb.KeyValue) *time.Duration {
	if d := secondsOf(a); d != nil && *d >= 0 {
		return d
	}
	return nil
}

// secondsOf is the number of seconds a holds, which can be negative, nil when
// it holds none.
func secondsOf(a *commonpb.KeyValue) *time.Duration {
	v, ok := a.GetValue().GetValue().(*commonpb.AnyValue_DoubleValue)
	if !ok {
		return nil
	}
	return seconds(v.DoubleValue)
}

// seconds is n seconds, nil for a number no length of time can have.
func seconds(n float64) *time.Duration {
	nanos := math.Round(n * float64(time.Second))
	if math.IsNaN(nanos) || math.Abs(nanos) >= math.MaxInt64 {
		return nil
	}
	d := time.Duration(nanos)
	return &d
}

// timeOf is the time nanos nanoseconds after 1970-01-01 UTC, zero when nanos
// is 0, OpenTelemetry's word for no time, or past what a time can hold.
func timeOf(nanos uint64) time.Time {
	if nanos == 0 || nanos > math.MaxInt64 {
		return time.Time{}
	}
	return time.Unix(0, int64(nanos))
}
