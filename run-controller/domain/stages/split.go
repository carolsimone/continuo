package stages

import (
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// SystemTime is what one system spent on attempts: its stages of known length added
// up, nil when it has none, and whether a stage of its is unknown.
type SystemTime struct {
	Length  *time.Duration
	Unknown bool
}

// Known is what the system spent when nothing of it is unknown; nil otherwise, and
// when it spent nothing.
func (t SystemTime) Known() *time.Duration {
	if t.Unknown {
		return nil
	}
	return t.Length
}

// Split is the time of attempts added up, split by the system that spent it: each
// stage counts for the system it is named after. The ui splits the attempts of a
// completed task the same way (splitTime in ui/src/client/attempt-stages/stages.ts), and both are
// held to testdata/time_split.json. Its zero value holds no attempt.
type Split struct {
	// Whole is the whole time of the attempts.
	Whole                                    time.Duration
	Continuo, Kubernetes, Runtime, Warehouse SystemTime
	// NoBreakdown is the time of the runtime and the warehouse together, of the
	// attempts of which nobody told how it splits between the two; nil when there
	// are none.
	NoBreakdown *time.Duration
	// Unknown is the part of Whole that went to stages of unknown length.
	Unknown time.Duration
	// WholeIncomplete marks a Whole that is not all of the attempts' time (WholeIsKnown).
	WholeIncomplete bool
}

// Add adds the time of one attempt, with its stages and its whole time as Of gives
// them. endRecorded tells whether anybody recorded when the attempt ended.
func (s *Split) Add(list []Stage, whole time.Duration, endRecorded bool) {
	s.Whole += whole
	s.Unknown += whole
	s.WholeIncomplete = s.WholeIncomplete || !WholeIsKnown(list, endRecorded)
	for _, stage := range list {
		if stage.State == model.AttemptStageStateUnknown {
			s.markUnknown(stage.Name)
			continue
		}
		s.Unknown -= stage.Length
		addTo(s.partOf(stage.Name), stage.Length)
	}
}

// partOf is the part of the split that a stage of known length counts for.
func (s *Split) partOf(stage model.AttemptStage) **time.Duration {
	if stage == model.AttemptStageRuntime {
		return &s.NoBreakdown
	}
	return &s.systemOf(stage).Length
}

// markUnknown marks the systems that a stage of unknown length can have been the
// time of. An unknown runtime with no breakdown can hold warehouse time too.
func (s *Split) markUnknown(stage model.AttemptStage) {
	s.systemOf(stage).Unknown = true
	if stage == model.AttemptStageRuntime {
		s.Warehouse.Unknown = true
	}
}

// systemOf is the system that spends a stage's time.
func (s *Split) systemOf(stage model.AttemptStage) *SystemTime {
	switch stage {
	case model.AttemptStageContinuoLeaseWait, model.AttemptStageContinuoWait, model.AttemptStageContinuoEnd:
		return &s.Continuo
	case model.AttemptStageKubernetesWait, model.AttemptStageKubernetesStart:
		return &s.Kubernetes
	case model.AttemptStageWarehouseTime:
		return &s.Warehouse
	default:
		return &s.Runtime
	}
}

func addTo(sum **time.Duration, length time.Duration) {
	if *sum != nil {
		length += **sum
	}
	*sum = &length
}

// WholeIsKnown reports whether the whole time Of gives is all of an attempt's time,
// for an attempt with these stages. It is not when nobody recorded its end
// (endRecorded), nor when nobody told how long it waited for its node's lease.
func WholeIsKnown(list []Stage, endRecorded bool) bool {
	return endRecorded && !slices.ContainsFunc(list, func(s Stage) bool {
		return s.Name == model.AttemptStageContinuoLeaseWait && s.State == model.AttemptStageStateUnknown
	})
}
