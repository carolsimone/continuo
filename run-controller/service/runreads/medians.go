package runreads

import (
	"slices"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// medianRuns is how many succeeded runs a node's medians are of, at most: its
// newest ones.
const medianRuns = 10

// Median is the median of one number, and how many runs have that number.
type Median struct {
	Value int64
	Runs  int
}

// StageMedian is the median of how long one stage lasted, in milliseconds.
type StageMedian struct {
	Stage        model.AttemptStage
	Milliseconds Median
}

// Medians are the medians of a node's numbers over its newest succeeded runs, as
// many as Runs. Stages holds the stages a run has a time for, in the order they
// happen; a median is nil when no run has its number.
type Medians struct {
	Runs                int
	Stages              []StageMedian
	WholeMilliseconds   *Median
	CPUTimeMilliseconds *Median
	MemoryPeakBytes     *Median
}

// mediansOf is the medians over the newest medianRuns of tasks, newest first,
// whose latest attempt succeeded, each with the numbers of that attempt. A number
// the attempt does not have takes no place in its median: a stage that is unknown
// or that the attempt did not have, a whole time with an end or a continuo lease
// wait nobody told, and what nobody measured.
func mediansOf(tasks []NodeTask) Medians {
	lengths := map[model.AttemptStage][]int64{}
	var wholes, cpuTimes, memoryPeaks []int64
	var m Medians
	for _, task := range tasks {
		if m.Runs == medianRuns {
			break
		}
		if len(task.Attempts) == 0 {
			continue
		}
		a := task.Attempts[len(task.Attempts)-1]
		if run.AttemptStatus(a.Status) != run.AttemptSucceeded {
			continue
		}
		m.Runs++
		for _, s := range a.Stages {
			if s.State != model.AttemptStageStateUnknown {
				lengths[s.Name] = append(lengths[s.Name], s.Length.Milliseconds())
			}
		}
		if a.wholeIsKnown() {
			wholes = append(wholes, a.Whole.Milliseconds())
		}
		if a.Telemetry == nil {
			continue
		}
		if used := a.Telemetry.Measured.CPUTime; used != nil {
			cpuTimes = append(cpuTimes, used.Milliseconds())
		}
		if peak := a.Telemetry.Measured.MemoryPeakBytes; peak != nil {
			memoryPeaks = append(memoryPeaks, *peak)
		}
	}
	for _, stage := range model.AttemptStages() {
		if of := medianOf(lengths[stage]); of != nil {
			m.Stages = append(m.Stages, StageMedian{Stage: stage, Milliseconds: *of})
		}
	}
	m.WholeMilliseconds, m.CPUTimeMilliseconds, m.MemoryPeakBytes = medianOf(wholes), medianOf(cpuTimes), medianOf(memoryPeaks)
	return m
}

// medianOf is the median of values, which are zero or more; nil when there are
// none. For an even count it is the mean of the middle two, rounded half up.
func medianOf(values []int64) *Median {
	if len(values) == 0 {
		return nil
	}
	slices.Sort(values)
	middle := len(values) / 2
	value := values[middle]
	if len(values)%2 == 0 {
		below := values[middle-1]
		value = below + (value-below+1)/2
	}
	return &Median{Value: value, Runs: len(values)}
}
