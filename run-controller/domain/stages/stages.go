// Package stages works out the stages of an attempt: where its time went, one
// stage after the other, each named after the system that spent it. It is the
// only place that does, so every reader of an attempt shows the same numbers.
package stages

import (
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
	// ended. A FinishedAt with no StartedAt before it does not count: it is the
	// end of an init step when the main container never started, and no time at
	// all when Kubernetes could not tell when the container ended.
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
// whole time to the millisecond when none is unknown.
func Of(m Moments, now time.Time) (list []Stage, whole time.Duration) {
	if m.DispatchedAt == nil {
		return nil, 0
	}
	points := m.points()
	list = make([]Stage, 0, len(points))

	var first, latest time.Time
	settle := func(t time.Time) time.Time {
		if t = t.Truncate(time.Millisecond); t.After(latest) {
			latest = t
		}
		return latest
	}
	last := -1
	for i, p := range points {
		if p.at == nil {
			continue
		}
		at := settle(*p.at)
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

	state, end := model.AttemptStageStateCurrent, now
	switch {
	case m.Status.IsFinal() && m.EndRecordedAt == nil:
		state, end = model.AttemptStageStateUnknown, latest
	case m.Status.IsFinal():
		state, end = model.AttemptStageStateEnded, *m.EndRecordedAt
	}
	end = settle(end)
	since, furthest := *points[last].at, m.furthest(points[last].starts)
	if furthest != points[last].starts {
		state = model.AttemptStageStateUnknown
	}
	for _, p := range points[last:] {
		s := Stage{Name: p.starts, State: state}
		if state != model.AttemptStageStateUnknown {
			s.Length = end.Sub(since)
		}
		list = append(list, s)
		if p.starts == furthest {
			break
		}
	}
	return list, end.Sub(first)
}

// unseenEnds are the failure reasons of an attempt whose end nobody saw: its
// pod, its Job or continuo's own record of it was gone by then. Its main
// container can have run, though nobody told when it started.
var unseenEnds = []model.FailureReason{
	model.FailureReasonNodeLost, model.FailureReasonJobMissing, model.FailureReasonAttemptLost,
}

// furthest is the last stage the attempt can have been in, when after is the
// stage after its last known moment. It is after itself unless a moment can have
// happened that nobody told:
//   - the end of the main container of an attempt that has ended, when that
//     container ran, as its start was told or the attempt succeeded, or can have
//     run, as nobody saw how the attempt ended;
//   - any moment before the start of the main container, on an attempt that keeps
//     no node telemetry.
func (m Moments) furthest(after model.AttemptStage) model.AttemptStage {
	ran := m.StartedAt != nil || m.Status == run.AttemptSucceeded
	switch {
	case m.Status.IsFinal() && (ran || slices.Contains(unseenEnds, m.FailureReason)):
		return model.AttemptStageContinuoEnd
	case m.Telemetry == nil && m.StartedAt == nil:
		return model.AttemptStageKubernetesStart
	default:
		return after
	}
}

// points is the line of the attempt's life. It starts with the lease wait only
// when the attempt had one, or when it is not known whether it had.
func (m Moments) points() []point {
	var kept run.AttemptTelemetry
	if m.Telemetry != nil {
		kept = *m.Telemetry
	}
	finished := m.FinishedAt
	if m.StartedAt == nil || finished != nil && finished.Before(*m.StartedAt) {
		finished = nil
	}
	line := []point{
		{model.AttemptStageContinuoLeaseWait, kept.TaskReadyAt},
		{model.AttemptStageContinuoWait, m.DispatchedAt},
		{model.AttemptStageKubernetesWait, kept.JobCreatedAt},
		{model.AttemptStageKubernetesStart, kept.PodHasMachineAt},
		{model.AttemptStageRuntime, m.StartedAt},
		{model.AttemptStageContinuoEnd, finished},
	}
	if !m.First || (m.Telemetry != nil && kept.TaskReadyAt == nil) {
		return line[1:]
	}
	return line
}
