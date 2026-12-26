package projection

import (
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRun is a completed run of a schedule with what its nodes' time is worked out
// from: the moments of every attempt of every task.
type TimedRun struct {
	RunSummary
	// Tasks are the run's tasks, in no particular order.
	Tasks []TimedTask
}

// TimedTask is one task of a TimedRun: the node it ran and when the parts of its
// attempts happened.
type TimedTask struct {
	ProjectName string
	SchemaName  string
	TableName   string
	// NodeType is the node's type in the run's release; empty when the run names no
	// release.
	NodeType string
	// Attempts are the moments of the task's attempts, in attempt order; empty on a
	// task that never got one, such as one that inherited its node's success. The
	// telemetry of each holds only moments and the split of the runtime.
	Attempts []stages.Moments
}
