// Package stages works out the stages of an attempt: where its time went, one
// stage after the other, each named after the system that spent it. It is the
// only place that does, so every reader of an attempt shows the same numbers.
package stages

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// Moments is what run-controller knows of when the parts of one attempt
// happened. A nil moment is one nobody told it.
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
	// Ended is whether the attempt has ended, and EndRecordedAt when
	// run-controller recorded it.
	Ended         bool
	EndRecordedAt *time.Time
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
// told. The stage after the last moment known is the one the attempt is in now,
// or the one it ended in, which lasts until its end was recorded; the attempt has
// no stage after it. An attempt that was never dispatched has no stages.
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

	open, end := model.AttemptStageStateCurrent, now
	switch {
	case m.Ended && m.EndRecordedAt == nil:
		open, end = model.AttemptStageStateUnknown, latest
	case m.Ended:
		open, end = model.AttemptStageStateEnded, *m.EndRecordedAt
	}
	end = settle(end)
	if m.Telemetry == nil && m.StartedAt == nil {
		// Only the main container's moments say how far such an attempt got, and
		// it has none: any of the three stages before them can be its last.
		for _, p := range points[last : last+3] {
			list = append(list, Stage{Name: p.starts, State: model.AttemptStageStateUnknown})
		}
		return list, end.Sub(first)
	}
	list = append(list, Stage{Name: points[last].starts, State: open, Length: end.Sub(*points[last].at)})
	return list, end.Sub(first)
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
