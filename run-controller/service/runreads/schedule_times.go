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

// DefaultPerformanceRuns is over how many of the times it got to its end a schedule's
// performance is told when the caller sets none; MaxPerformanceRuns is the most it is
// told over.
const (
	DefaultPerformanceRuns = 14
	MaxPerformanceRuns     = 30
)

// ScheduleTimes tells how long a schedule takes when it runs to its end, and where that
// time goes.
type ScheduleTimes struct {
	runs  repository.TimedRunReader
	clock ports.Clock
}

// NewScheduleTimes returns a ScheduleTimes over runs, which measures an attempt that
// nobody said has ended up to now on clock.
func NewScheduleTimes(runs repository.TimedRunReader, clock ports.Clock) *ScheduleTimes {
	return &ScheduleTimes{runs: runs, clock: clock}
}

// SchedulePerformance is where the time went the last times a schedule got to its end:
// of each time, the newest first, and of each node over them. It is of the tasks that
// count for the schedule alone (repository.TimedRunReader).
type SchedulePerformance struct {
	Runs  []ScheduleTime
	Nodes []NodeSystemMedians
}

// ScheduleTime is one time a schedule got to its end: the run in which it did, the
// Earlier runs that one continues, the oldest first, and how long they took together.
type ScheduleTime struct {
	projection.RunSummary
	Earlier []projection.RunSummary
	// NodeTime is the time of every attempt of every node, added up; nil when no attempt
	// was dispatched.
	NodeTime *stages.Split
	// Length is the length of every run (lengthOf), added up, so the time between two
	// runs is not in it.
	Length time.Duration
}

// NodeSystemMedians are the medians of a node's times, in milliseconds, over the Runs
// times the schedule got to its end in which an attempt of the node succeeded, each with
// the times of the newest one that did. A median is nil when none of them has its time.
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

// Performance tells where the time went the last times tenantID's schedule got to its
// end, at most as many as runs says. A count below 1 becomes DefaultPerformanceRuns, one
// above MaxPerformanceRuns becomes MaxPerformanceRuns.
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
	for end, last := range stored {
		total := ScheduleTime{RunSummary: last.RunSummary}
		total.add(nodes, end, last, now)
		for _, earlier := range slices.Backward(last.Earlier) {
			total.add(nodes, end, earlier, now)
		}
		for _, earlier := range last.Earlier {
			total.Earlier = append(total.Earlier, earlier.RunSummary)
		}
		p.Runs = append(p.Runs, total)
	}
	for _, node := range nodes {
		p.Nodes = append(p.Nodes, node.medians())
	}
	slices.SortFunc(p.Nodes, slowestFirst)
	return p, nil
}

// add adds the time of the run r, read at now, to t, and the times of its nodes to their
// samples in nodes. end tells apart the times the schedule got to its end, and the runs
// of one are added the newest first.
func (t *ScheduleTime) add(nodes map[run.NodeID]*nodeSamples, end int, r projection.TimedRun, now time.Time) {
	t.Length += lengthOf(r)
	for _, task := range r.Tasks {
		node := samplesFor(nodes, r, task)
		for i, attempt := range task.Attempts {
			list, whole := stages.Of(attempt, now)
			if len(list) == 0 {
				continue
			}
			if t.NodeTime == nil {
				t.NodeTime = &stages.Split{}
			}
			endRecorded := attempt.EndRecordedAt != nil
			t.NodeTime.Add(list, whole, endRecorded)
			if i == len(task.Attempts)-1 && attempt.Status == run.AttemptSucceeded {
				node.add(end, list, whole, endRecorded)
			}
		}
	}
}

// lengthOf is how long the schedule took in the run r: from the creation of the run to
// the end of the last attempt of its tasks, zero when none has ended. A task that does
// not count for the schedule is not among them, so one that ends last is not waited for.
func lengthOf(r projection.TimedRun) time.Duration {
	end := r.CreatedAt
	for _, task := range r.Tasks {
		for _, attempt := range task.Attempts {
			if attempt.EndRecordedAt != nil && attempt.EndRecordedAt.After(end) {
				end = *attempt.EndRecordedAt
			}
		}
	}
	return end.Sub(r.CreatedAt)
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

// nodeSamples are the times that the medians of a node are taken of, at most one for each
// time the schedule got to its end. ends counts them, and lastEnd is the latest one added.
// node is its task in the newest run that has one, and nodeAt when that run was created.
type nodeSamples struct {
	node                                                  projection.TimedTask
	nodeAt                                                time.Time
	ends, lastEnd                                         int
	whole                                                 []int64
	continuo, kubernetes, runtime, warehouse, noBreakdown []int64
}

// samplesFor returns the samples in nodes of the node of task, a task of the run r. A node
// gets its samples with its first task, and keeps the task of the newest run. That is not
// always the first one: when a rerun finished an old run after a newer run, the old run
// comes before the newer one.
func samplesFor(nodes map[run.NodeID]*nodeSamples, r projection.TimedRun, task projection.TimedTask) *nodeSamples {
	id := run.NodeID{ProjectName: task.ProjectName, SchemaName: task.SchemaName, TableName: task.TableName}
	samples := nodes[id]
	if samples == nil {
		samples = &nodeSamples{node: task, nodeAt: r.CreatedAt, lastEnd: -1}
		nodes[id] = samples
	}
	if r.CreatedAt.After(samples.nodeAt) {
		samples.node, samples.nodeAt = task, r.CreatedAt
	}
	return samples
}

// add adds the times of an attempt that succeeded when the schedule got to its end, end
// telling which time. A second attempt for the same end adds nothing. A time that is not
// known takes no place.
func (s *nodeSamples) add(end int, list []stages.Stage, whole time.Duration, endRecorded bool) {
	if s.lastEnd == end {
		return
	}
	s.ends, s.lastEnd = s.ends+1, end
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
		Runs: s.ends, Whole: medianOf(s.whole),
		Continuo: medianOf(s.continuo), Kubernetes: medianOf(s.kubernetes), Runtime: medianOf(s.runtime), Warehouse: medianOf(s.warehouse),
		NoBreakdown: medianOf(s.noBreakdown),
	}
}
