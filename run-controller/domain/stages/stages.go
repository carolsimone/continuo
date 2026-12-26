// Package stages works out the stages of an attempt: where its time went, one
// stage after the other, each named after the system that spent it. Every read of an
// attempt that run-controller answers gets its stages from here, so all of them say
// the same.
package stages

import (
	"cmp"
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// Moments is what run-controller knows of one attempt's life: when its parts
// happened, and how it ended. A nil moment is one nobody told it.
type Moments struct {
	// First marks a task's first attempt, the only one that can have waited for
	// its node's lease.
	First bool
	// DispatchedAt is nil on an attempt that was refused, never dispatched.
	DispatchedAt *time.Time
	// Telemetry is what the attempt keeps of its node telemetry; nil when it
	// keeps none, so nothing is known of its lease wait, its Job or its pod.
	Telemetry *run.AttemptTelemetry
	// StartedAt and FinishedAt are when the attempt's main container started and
	// ended, as Kubernetes tells it in whole seconds; the pod's own moments in
	// Telemetry come before them. A FinishedAt with no StartedAt before it does
	// not count: it is the end of an init step, or of a main container that could
	// not start, when the main container never started, and it does not say when
	// the container ended when the clock of the pod's machine was set back between
	// the two.
	StartedAt  *time.Time
	FinishedAt *time.Time
	// Status is the attempt's status, EndRecordedAt when run-controller recorded
	// its end, and FailureReason why it failed, "" when it did not.
	Status        run.AttemptStatus
	EndRecordedAt *time.Time
	FailureReason model.FailureReason
}

// Stage is one part of an attempt's time. Length is how long it lasted, how long
// it has lasted so far when State is current, and 0 when State is unknown.
type Stage struct {
	Name   model.AttemptStage
	State  model.AttemptStageState
	Length time.Duration
}

// point is a moment on the line of an attempt's life: the start of a stage, and
// the end of the stage before it.
type point struct {
	starts model.AttemptStage
	at     *time.Time
}

// Of works out the stages of the attempt m describes, in the order they
// happened, and the whole time from the first moment known of the attempt to its
// end, or to now while it goes on. A stage lasts from the moment that starts it
// to the moment that starts the next one, and is unknown when either was not
// told. The stage after the last moment known is the last one listed: the attempt
// is in it now, or ended in it, and then it lasts until that end was recorded.
// But when the attempt can have got further (furthest), that stage and every
// later one it can have been in are listed, all unknown. An attempt that was
// never dispatched has no stages.
//
// The moments come from several clocks, one of them in whole seconds. A moment
// earlier than the one before it counts as that one, and every moment as a whole
// number of milliseconds: so no stage is below zero, and the stages add up to the
// whole time to the millisecond when none is unknown. A moment later than the
// attempt's end, or than now while it goes on, counts as that end or as now.
// run-controller stamps these two itself, as it does the first moment, so nothing
// that others tell of the attempt changes its whole time.
func Of(m Moments, now time.Time) (list []Stage, whole time.Duration) {
	if m.DispatchedAt == nil {
		return nil, 0
	}
	state, end := model.AttemptStageStateCurrent, &now
	switch {
	case m.Status.IsFinal() && m.EndRecordedAt == nil:
		state, end = model.AttemptStageStateUnknown, nil
	case m.Status.IsFinal():
		state, end = model.AttemptStageStateEnded, m.EndRecordedAt
	}
	points := m.points()
	list = make([]Stage, 0, len(points))

	var first, latest time.Time
	settle := func(t *time.Time) time.Time {
		if end != nil {
			t = earlier(t, end)
		}
		if at := t.Truncate(time.Millisecond); at.After(latest) {
			latest = at
		}
		return latest
	}
	last := -1
	for i, p := range points {
		if p.at == nil {
			continue
		}
		at := settle(p.at)
		if last < 0 {
			first = at
		}
		points[i].at, last = &at, i
	}

	for i, p := range points[:last] {
		s := Stage{Name: p.starts, State: model.AttemptStageStateUnknown}
		if next := points[i+1]; p.at != nil && next.at != nil {
			s.State, s.Length = model.AttemptStageStateEnded, next.at.Sub(*p.at)
		}
		list = append(list, s)
	}

	over := latest
	if end != nil {
		over = settle(end)
	}
	since, furthest := *points[last].at, m.furthest(points[last].starts)
	if furthest != points[last].starts {
		state = model.AttemptStageStateUnknown
	}
	for _, p := range points[last:] {
		s := Stage{Name: p.starts, State: state}
		if state != model.AttemptStageStateUnknown {
			s.Length = over.Sub(since)
		}
		list = append(list, s)
		if p.starts == furthest {
			break
		}
	}
	return list, over.Sub(first)
}

// unseenEnds are the failure reasons of an attempt whose pod, Job or own record
// in continuo was gone when it ended. When nobody told an end of its main
// container, that container can have run, though nobody told when it started.
var unseenEnds = []model.FailureReason{
	model.FailureReasonNodeLost, model.FailureReasonJobMissing, model.FailureReasonAttemptLost,
}

// furthest is the last stage the attempt can have been in, when after is the
// stage after its last known moment. It is after itself unless a moment can have
// happened that nobody told:
//   - the end of the main container of an attempt that has ended, when that
//     container ran (ran), or can have run, as nobody saw how the attempt ended;
//   - any moment before the start of the main container, on an attempt that keeps
//     no node telemetry.
func (m Moments) furthest(after model.AttemptStage) model.AttemptStage {
	switch {
	case m.Status.IsFinal() && (m.ran() || slices.Contains(unseenEnds, m.FailureReason)):
		return model.AttemptStageContinuoEnd
	case m.Telemetry == nil && m.StartedAt == nil:
		return model.AttemptStageKubernetesStart
	default:
		return after
	}
}

// ran reports whether it is known that the attempt's main container ran:
// Kubernetes or the pod told when it started, the pod told how its time splits up,
// or the attempt succeeded.
func (m Moments) ran() bool {
	told := m.Telemetry != nil && (m.Telemetry.MainContainerStartedAt != nil || m.Telemetry.Measured.HasBreakdown())
	return told || m.StartedAt != nil || m.Status == run.AttemptSucceeded
}

// points is the line of the attempt's life. It starts with the lease wait only
// when the attempt had one, or when it is not known whether it had.
func (m Moments) points() []point {
	var kept run.AttemptTelemetry
	if m.Telemetry != nil {
		kept = *m.Telemetry
	}
	line := append([]point{
		{model.AttemptStageContinuoLeaseWait, kept.TaskReadyAt},
		{model.AttemptStageContinuoWait, m.DispatchedAt},
		{model.AttemptStageKubernetesWait, kept.JobCreatedAt},
		{model.AttemptStageKubernetesStart, kept.PodHasMachineAt},
	}, m.runtimePoints(kept)...)
	if !m.First || (m.Telemetry != nil && kept.TaskReadyAt == nil) {
		return line[1:]
	}
	return line
}

// runtimePoints is the line from the start of the main container to the start of
// the continuo end. The pod's own moments, to the millisecond, come before the
// ones Kubernetes tells.
//
// With the split of the runtime the line has its three stages, each as long as
// the pod told. The split of a container that was killed stops before its end:
// the time it does not cover is runtime work, or runtime start while the node's
// code had not started. When nobody saw the end, only a runtime start that was
// over by the pod's last words is known. Without the split the runtime is one
// stage.
func (m Moments) runtimePoints(kept run.AttemptTelemetry) []point {
	started, exited := cmp.Or(kept.MainContainerStartedAt, m.StartedAt), kept.RuntimeExitedAt
	if exited == nil && m.StartedAt != nil && m.FinishedAt != nil && !m.FinishedAt.Before(*m.StartedAt) {
		exited = m.FinishedAt
	}
	split := kept.Measured
	if !split.HasBreakdown() {
		return []point{{model.AttemptStageRuntime, started}, {model.AttemptStageContinuoEnd, exited}}
	}

	codeStarted := split.RuntimeWork != nil
	var queries, work *time.Time
	switch {
	case started == nil, exited == nil && !codeStarted:
	case exited == nil:
		queries = after(started, *split.RuntimeStart)
	case codeStarted:
		queries = after(started, *split.RuntimeStart)
		work = after(queries, *split.WarehouseTime)
		exited = m.runtimeEnd(exited, after(work, *split.RuntimeWork))
		queries, work = earlier(queries, exited), earlier(work, exited)
	default:
		exited = m.runtimeEnd(exited, after(after(started, *split.RuntimeStart), *split.WarehouseTime))
		queries = after(exited, -*split.WarehouseTime)
	}
	line := []point{{model.AttemptStageRuntimeStart, started}, {model.AttemptStageWarehouseTime, queries}}
	if codeStarted || exited == nil {
		line = append(line, point{model.AttemptStageRuntimeWork, work})
	}
	return append(line, point{model.AttemptStageContinuoEnd, exited})
}

// runtimeEnd is when the runtime exited, given that moment as it was told and the
// moment its split ends: the later of the two, because Kubernetes tells it in whole
// seconds and the pod on a clock that can drift from continuo's. But the runtime
// never exited after the attempt's end was recorded, whatever the two say. When
// that end is not known, nothing limits the split, and the told moment stands.
func (m Moments) runtimeEnd(exited, split *time.Time) *time.Time {
	if m.EndRecordedAt == nil {
		return exited
	}
	if split.After(*exited) {
		exited = split
	}
	return earlier(exited, m.EndRecordedAt)
}

// after is the moment d after t.
func after(t *time.Time, d time.Duration) *time.Time {
	at := t.Add(d)
	return &at
}

// earlier is the first of two moments.
func earlier(a, b *time.Time) *time.Time {
	if a.After(*b) {
		return b
	}
	return a
}
