// Package telemetryexport makes the OpenTelemetry spans of an attempt, as node
// telemetry export sends them to the address the tenant set. The span list
// (pkg/nodetelemetry/spans.yaml) says what each span and each attribute means and
// when it is missing.
package telemetryexport

import (
	"crypto/sha256"
	"slices"
	"strconv"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// TraceID and SpanID are OpenTelemetry's IDs. They are made from the attempt's own
// ID, so an attempt that is sent twice has the same IDs both times.
type (
	TraceID [16]byte
	SpanID  [8]byte
)

// Trace is one attempt: its spans, the attempt span first, and the attributes that
// every one of them has.
type Trace struct {
	ID         TraceID
	Attributes []Attribute
	Spans      []Span
}

// Span is one span of a trace. Its times are on the worker's clock.
type Span struct {
	ID SpanID
	// Parent is the zero SpanID on the attempt span, the root of the trace.
	Parent     SpanID
	Name       string
	Start, End time.Time
	// Client is true for a query, which the node's runtime sent to the warehouse.
	Client bool
	// Failed is true for a query that failed.
	Failed     bool
	Attributes []Attribute
}

// Attribute is a name of the span list with its value: a string, an int64, a
// float64 or a bool.
type Attribute struct {
	Name  string
	Value any
}

// Of is the trace of the attempt that task names and rec, its exit record,
// describes. storedAt is when the worker learned that execution-controller stored
// the record, and engine the install's warehouse engine.
//
// Every time is on the worker's clock. The two moments of task are on continuo's,
// and rec.ClockOffset turns them; while it is not known, the two clocks count as
// one.
func Of(task protocol.TaskAttempt, rec attempt.Record, storedAt time.Time, engine string) Trace {
	trace := Trace{ID: traceID(rec.Attempt), Attributes: identity(task)}
	stages := stagesOf(task, rec, storedAt)

	root := Span{ID: trace.spanID("attempt"), Name: nodetelemetry.SpanAttempt, Start: stages[0].start, End: storedAt, Attributes: usage(rec)}
	spans := make([]Span, 0, 1+len(stages)+len(rec.NodeTelemetry.Queries))
	spans = append(spans, root)
	for _, s := range stages {
		spans = append(spans, Span{ID: trace.spanID("stage " + s.name), Parent: root.ID, Name: s.name, Start: s.start, End: s.end,
			Attributes: []Attribute{{nodetelemetry.AttrStageTime, (s.length() - s.waited).Seconds()}}})
	}
	if first := slices.IndexFunc(stages, stage.isRuntime); first >= 0 && rec.NodeTelemetry.HasBreakdown() {
		var waited time.Duration
		last := first
		for i := first; i < len(stages) && stages[i].isRuntime(); i++ {
			waited, last = waited+stages[i].waited, i
		}
		started, _ := runtimeMoments(rec)
		if started.IsZero() {
			started = stages[first].start
		}
		spans[0].Attributes = append(spans[0].Attributes, Attribute{nodetelemetry.AttrWarehouseTime, waited.Seconds()},
			Attribute{nodetelemetry.AttrQueryCount, queryCount(rec.NodeTelemetry)})
		for _, q := range rec.NodeTelemetry.Queries {
			sentIn := last
			if q.BeforeCodeStart {
				sentIn = first
			}
			span := querySpan(q, started, engine)
			span.ID, span.Parent = trace.spanID("query "+strconv.FormatInt(q.Position, 10)), trace.spanID("stage "+stages[sentIn].name)
			spans = append(spans, span)
		}
	}
	trace.Spans = spans
	return trace
}

// traceID is the trace ID of the attempt with this ID.
func traceID(attemptID string) TraceID {
	sum := sha256.Sum256([]byte("continuo attempt " + attemptID))
	return TraceID(sum[:16])
}

// spanID is the ID of the span of t that of names.
func (t Trace) spanID(of string) SpanID {
	sum := sha256.Sum256(append(t.ID[:], of...))
	return SpanID(sum[:8])
}

// identity are the attributes that name the attempt.
func identity(task protocol.TaskAttempt) []Attribute {
	return []Attribute{
		{nodetelemetry.AttrTenantID, task.Tenant},
		{nodetelemetry.AttrProjectName, task.Project},
		{nodetelemetry.AttrNodeSchema, task.Schema},
		{nodetelemetry.AttrNodeTable, task.Table},
		{nodetelemetry.AttrScheduleName, task.Schedule},
		{nodetelemetry.AttrRunID, task.Run},
		{nodetelemetry.AttrTaskID, task.Task},
		{nodetelemetry.AttrAttemptNumber, int64(task.Number)},
		{nodetelemetry.AttrReleaseID, task.Release},
	}
}

// usage are the attributes of the attempt span that tell where the attempt ran and
// what it used, without the ones that are not known.
func usage(rec attempt.Record) []Attribute {
	var out []Attribute
	if pod := rec.Telemetry.PodName; pod != "" {
		out = append(out, Attribute{nodetelemetry.AttrK8SPodName, pod})
	}
	if machine := rec.Telemetry.MachineName; machine != "" {
		out = append(out, Attribute{nodetelemetry.AttrK8SNodeName, machine})
	}
	if cpu := rec.NodeTelemetry.CPUTime; cpu != nil {
		out = append(out, Attribute{nodetelemetry.AttrCPUTime, cpu.Seconds()})
	}
	if peak := rec.NodeTelemetry.MemoryPeakBytes; peak != nil {
		out = append(out, Attribute{nodetelemetry.AttrMemoryPeak, *peak})
	}
	return out
}

// queryCount is how many queries of the attempt ended, the ones its query list
// leaves out included.
func queryCount(n model.NodeTelemetry) int64 {
	var count int64
	for _, totals := range n.QueryTotals {
		count += totals.Count
	}
	return count
}

// querySpan is the span of q, without its IDs, of an attempt whose main container
// started at started.
func querySpan(q model.ListedQuery, started time.Time, engine string) Span {
	name := q.Kind
	attributes := []Attribute{{nodetelemetry.AttrDBSystemName, SystemName(engine)}, {nodetelemetry.AttrDBOperationName, q.Kind}}
	if q.Table != "" {
		name += " " + q.Table
		attributes = append(attributes, Attribute{nodetelemetry.AttrDBCollectionName, q.Table})
	}
	if q.Rows != nil {
		attributes = append(attributes, Attribute{nodetelemetry.AttrDBResponseReturnedRows, *q.Rows})
	}
	if q.Failed {
		attributes = append(attributes, Attribute{nodetelemetry.AttrErrorType, nodetelemetry.ErrorTypeOther})
	}
	attributes = append(attributes, Attribute{nodetelemetry.AttrQueryPosition, q.Position}, Attribute{nodetelemetry.AttrQueryBeforeCodeStart, q.BeforeCodeStart})
	sent := started.Add(q.SentAfter)
	return Span{Name: name, Start: sent, End: sent.Add(q.Time), Client: true, Failed: q.Failed, Attributes: attributes}
}

// SystemName is the span list's name of the warehouse engine that the install's
// setting names (WAREHOUSE_ENGINE).
func SystemName(engine string) string {
	if engine == "postgres" {
		return nodetelemetry.DBSystemNamePostgresql
	}
	return engine
}

// stage is one stage of an attempt that has a span. In a runtime one the node's runtime
// ran, and waited is the warehouse time inside it.
type stage struct {
	name       string
	runtime    bool
	start, end time.Time
	waited     time.Duration
}

func (s stage) length() time.Duration { return s.end.Sub(s.start) }

func (s stage) isRuntime() bool { return s.runtime }

// stagesOf are the stages of the attempt, from the first to the one it ended in,
// each from the end of the one before it, and the last until end. An attempt has at
// least its continuo wait.
//
// The moments come from several clocks, some of them in whole seconds. A moment
// before the one it follows counts as that one, and a moment after end as end, so no
// stage is below zero.
//
// run-controller works out the stages on continuo's own pages (run-controller/domain/stages).
// While every moment is known the two tell the same times, which
// pkg/nodetelemetry/testdata/attempt_stages.json holds both to. A stage whose start or
// end nobody told is unknown there. A span needs both, so here the moment counts as the
// next one told, and as end when there is none. And the split of a runtime whose code
// start is not known has one span here, as the span list says.
func stagesOf(task protocol.TaskAttempt, rec attempt.Record, end time.Time) []stage {
	n := rec.NodeTelemetry
	started, exited := runtimeMoments(rec)
	stages := []stage{
		{name: nodetelemetry.SpanContinuoWait, start: onWorkersClock(task.DispatchedAt, rec)},
		{name: nodetelemetry.SpanKubernetesWait, start: rec.Telemetry.JobCreatedAt},
		{name: nodetelemetry.SpanKubernetesStart, start: rec.Telemetry.PodHasMachineAt},
	}
	if !task.TaskReadyAt.IsZero() {
		stages = slices.Insert(stages, 0, stage{name: nodetelemetry.SpanContinuoLeaseWait, start: onWorkersClock(task.TaskReadyAt, rec)})
	}
	if before, after := runtimeSpans(rec.Runtime); before != "" && n.HasBreakdown() && !rec.Telemetry.CodeStartedAt.IsZero() {
		stages = append(stages, stage{name: before, runtime: true, start: started}, stage{name: after, runtime: true, start: codeStart(rec, started)})
	} else {
		stages = append(stages, stage{name: nodetelemetry.SpanRuntime, runtime: true, start: started})
	}
	stages = append(stages, stage{name: nodetelemetry.SpanContinuoEnd, start: exited})

	for len(stages) > 1 && stages[len(stages)-1].start.IsZero() {
		stages = stages[:len(stages)-1]
	}
	var latest time.Time
	for i := range stages {
		next := slices.IndexFunc(stages[i:], func(s stage) bool { return !s.start.IsZero() })
		if next < 0 {
			stages[i].start = end
			continue
		}
		at := stages[i+next].start
		if at.Before(latest) {
			at = latest
		}
		if at.After(end) {
			at = end
		}
		stages[i].start, latest = at, at
	}
	for i := range stages {
		stages[i].end = end
		if i+1 < len(stages) {
			stages[i].end = stages[i+1].start
		}
	}
	spreadWarehouseTime(stages, n, started)
	return stages
}

// onWorkersClock is at, a time of run-controller's, on the worker's clock.
func onWorkersClock(at time.Time, rec attempt.Record) time.Time {
	if at.IsZero() {
		return at
	}
	return at.Add(rec.ClockOffset.Offset)
}

// runtimeSpans are the names of the runtime start and the runtime work of a node
// that runtime runs, both empty when it is not known.
func runtimeSpans(runtime model.NodeRuntime) (start, work string) {
	switch runtime {
	case model.NodeRuntimeDbt:
		return nodetelemetry.SpanDbtStart, nodetelemetry.SpanDbtWork
	case model.NodeRuntimePython:
		return nodetelemetry.SpanPythonStart, nodetelemetry.SpanPythonWork
	default:
		return "", ""
	}
}

// runtimeMoments are when the attempt's main container started and when the node's
// runtime exited, zero while nobody told. The pod's own moments, to the millisecond,
// come before the ones Kubernetes tells in whole seconds. The runtime exited no
// earlier than the split of its time covers.
func runtimeMoments(rec attempt.Record) (started, exited time.Time) {
	started, exited = rec.Telemetry.MainContainerStartedAt, rec.Telemetry.RuntimeExitedAt
	if i := slices.IndexFunc(rec.Containers, func(c attempt.ContainerEnd) bool { return !c.Init && c.StartedAt != nil }); i >= 0 {
		main := rec.Containers[i]
		if started.IsZero() {
			started = *main.StartedAt
		}
		if exited.IsZero() && main.FinishedAt != nil && !main.FinishedAt.Before(*main.StartedAt) {
			exited = *main.FinishedAt
		}
	}
	if n := rec.NodeTelemetry; n.HasBreakdown() && !started.IsZero() && !exited.IsZero() {
		covered := started.Add(*n.RuntimeStart + *n.WarehouseTime)
		if n.RuntimeWork != nil {
			covered = covered.Add(*n.RuntimeWork)
		}
		if covered.After(exited) {
			exited = covered
		}
	}
	return started, exited
}

// codeStart is when the node's code started, in an attempt whose main container started
// at started. The two moments can come from different sends of the pod, each with a clock
// offset of its own, so the time between them can be off. It is no shorter than the
// runtime start, and no longer than that and the whole warehouse time, which the pod
// measured by one clock.
func codeStart(rec attempt.Record, started time.Time) time.Time {
	at := rec.Telemetry.CodeStartedAt
	if started.IsZero() {
		return at
	}
	first := started.Add(*rec.NodeTelemetry.RuntimeStart)
	last := first.Add(*rec.NodeTelemetry.WarehouseTime)
	switch {
	case at.Before(first):
		return first
	case at.After(last):
		return last
	default:
		return at
	}
}

// spreadWarehouseTime sets the warehouse time inside each of the runtime's stages.
// started is when the main container started, before any clock that disagrees moved the
// start of its stage. The pod told the runtime start less the warehouse time inside it,
// so what is left of that stage is warehouse time. The runtime work comes last, so what
// is left before it is warehouse time too. A time outside the runtime's stages counts as
// their nearer end.
func spreadWarehouseTime(stages []stage, n model.NodeTelemetry, started time.Time) {
	first := slices.IndexFunc(stages, stage.isRuntime)
	if first < 0 || !n.HasBreakdown() {
		return
	}
	start := &stages[first]
	if first+1 == len(stages) || !stages[first+1].isRuntime() {
		start.waited = min(*n.WarehouseTime, start.length())
		return
	}
	work := &stages[first+1]
	inside := func(at time.Time) time.Time {
		if at.Before(start.start) {
			return start.start
		}
		if at.After(work.end) {
			return work.end
		}
		return at
	}
	startDone := started.Add(*n.RuntimeStart)
	waitDone := startDone.Add(*n.WarehouseTime)
	start.waited = start.end.Sub(inside(startDone))
	work.waited = inside(waitDone).Sub(work.start)
}
