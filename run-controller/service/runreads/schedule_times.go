package runreads

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
	"github.com/carolsimone/continuo/run-controller/service/ports"
)

// DefaultPerformanceRuns is how many runs of a schedule its performance is told over
// when the caller sets none; MaxPerformanceRuns is the most it is told over.
const (
	DefaultPerformanceRuns = 14
	MaxPerformanceRuns     = 30
)

// ScheduleTimes tells where the time of a schedule's last runs went.
type ScheduleTimes struct {
	runs  repository.TimedRunReader
	clock ports.Clock
}

// NewScheduleTimes returns a ScheduleTimes over runs, which measures an attempt that
// nobody said has ended up to now on clock.
func NewScheduleTimes(runs repository.TimedRunReader, clock ports.Clock) *ScheduleTimes {
	return &ScheduleTimes{runs: runs, clock: clock}
}

// SchedulePerformance is where the time of a schedule's last runs went: of each run,
// newest first, and of each node over them.
type SchedulePerformance struct {
	Runs  []RunNodeTime
	Nodes []NodeSystemMedians
}

// RunNodeTime is a run and its node time: the time of every attempt of every node of
// it, added up. NodeTime is nil when no attempt of the run was dispatched.
type RunNodeTime struct {
	projection.RunSummary
	NodeTime *stages.Split
}

// NodeSystemMedians are the medians of a node's times, in milliseconds, over the Runs of
// the schedule in which the latest attempt of its task succeeded, each with the times of
// that attempt. A median is nil when none of these runs has its time.
type NodeSystemMedians struct {
	ProjectName string
	SchemaName  string
	TableName   string
	// NodeType is the node's type in the newest run it has a task in.
	NodeType string
	Runs     int

	Whole                                    *Median
	Continuo, Kubernetes, Runtime, Warehouse *Median
	// NoBreakdown is of the runtime and the warehouse together, of the attempts of
	// which nobody told how it splits between the two.
	NoBreakdown *Median
}

// Performance tells where the time of the newest runs of tenantID's schedule went, at
// most as many as runs says. A count below 1 becomes DefaultPerformanceRuns, one above
// MaxPerformanceRuns becomes MaxPerformanceRuns.
func (s *ScheduleTimes) Performance(ctx context.Context, tenantID, scheduleName string, runs int) (SchedulePerformance, error) {
	if runs < 1 {
		runs = DefaultPerformanceRuns
	}
	stored, err := s.runs.ListTimedRuns(ctx, tenantID, scheduleName, min(runs, MaxPerformanceRuns))
	if err != nil {
		return SchedulePerformance{}, err
	}
	now := s.clock.Now()
	var p SchedulePerformance
	nodes := map[run.NodeID]*nodeSamples{}
	for _, r := range stored {
		total := RunNodeTime{RunSummary: r.RunSummary}
		for _, task := range r.Tasks {
			total.NodeTime = addTask(total.NodeTime, samplesOf(nodes, task), task.Attempts, now)
		}
		p.Runs = append(p.Runs, total)
	}
	for _, node := range nodes {
		p.Nodes = append(p.Nodes, node.medians())
	}
	slices.SortFunc(p.Nodes, slowestFirst)
	return p, nil
}

// addTask adds the time of a task's attempts, read at now, to the node time of its run,
// which is nil until an attempt was dispatched, and the time of its latest attempt to
// the samples of its node when that one succeeded. It returns the node time.
func addTask(total *stages.Split, node *nodeSamples, attempts []stages.Moments, now time.Time) *stages.Split {
	for i, attempt := range attempts {
		list, whole := stages.Of(attempt, now)
		if len(list) == 0 {
			continue
		}
		if total == nil {
			total = &stages.Split{}
		}
		endRecorded := attempt.EndRecordedAt != nil
		total.Add(list, whole, endRecorded)
		if i == len(attempts)-1 && attempt.Status == run.AttemptSucceeded {
			node.add(list, whole, endRecorded)
		}
	}
	return total
}

// slowestFirst orders nodes by their median whole time, the longest first, and the
// ones that have none last; nodes of the same time by project, schema and table.
func slowestFirst(a, b NodeSystemMedians) int {
	whole := func(n NodeSystemMedians) int64 {
		if n.Whole == nil {
			return -1
		}
		return n.Whole.Value
	}
	return cmp.Or(
		cmp.Compare(whole(b), whole(a)),
		cmp.Compare(a.ProjectName, b.ProjectName), cmp.Compare(a.SchemaName, b.SchemaName), cmp.Compare(a.TableName, b.TableName),
	)
}

// nodeSamples are the times that the medians of a node are taken of.
type nodeSamples struct {
	node                                                  projection.TimedTask
	runs                                                  int
	whole                                                 []int64
	continuo, kubernetes, runtime, warehouse, noBreakdown []int64
}

// samplesOf is the samples of the node of task in nodes, which gets one when task is
// the first of its node.
func samplesOf(nodes map[run.NodeID]*nodeSamples, task projection.TimedTask) *nodeSamples {
	id := run.NodeID{ProjectName: task.ProjectName, SchemaName: task.SchemaName, TableName: task.TableName}
	if nodes[id] == nil {
		nodes[id] = &nodeSamples{node: task}
	}
	return nodes[id]
}

// add adds the times of one attempt. A time that is not known takes no place.
func (s *nodeSamples) add(list []stages.Stage, whole time.Duration, endRecorded bool) {
	s.runs++
	var split stages.Split
	split.Add(list, whole, endRecorded)
	if !split.WholeIncomplete {
		s.whole = append(s.whole, split.Whole.Milliseconds())
	}
	for _, part := range []struct {
		of   *[]int64
		took *time.Duration
	}{
		{&s.continuo, split.Continuo.Known()}, {&s.kubernetes, split.Kubernetes.Known()},
		{&s.runtime, split.Runtime.Known()}, {&s.warehouse, split.Warehouse.Known()}, {&s.noBreakdown, split.NoBreakdown},
	} {
		if part.took != nil {
			*part.of = append(*part.of, part.took.Milliseconds())
		}
	}
}

func (s *nodeSamples) medians() NodeSystemMedians {
	return NodeSystemMedians{
		ProjectName: s.node.ProjectName, SchemaName: s.node.SchemaName, TableName: s.node.TableName, NodeType: s.node.NodeType,
		Runs: s.runs, Whole: medianOf(s.whole),
		Continuo: medianOf(s.continuo), Kubernetes: medianOf(s.kubernetes), Runtime: medianOf(s.runtime), Warehouse: medianOf(s.warehouse),
		NoBreakdown: medianOf(s.noBreakdown),
	}
}
