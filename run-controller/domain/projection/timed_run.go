package projection

import (
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRun is a completed run of a schedule with what the time of the schedule's nodes
// is worked out from: the moments of every attempt of every task that counts for the
// schedule. repository.TimedRunReader says which tasks do.
type TimedRun struct {
	RunSummary
	// Tasks are the tasks of the run that count, in no particular order.
	Tasks []TimedTask
	// Earlier are the runs this one continues, the oldest first: the run it is a rerun
	// or a rebase of, the one that run came from, and so on. Each of them has none of
	// its own.
	Earlier []TimedRun
}

// TimedTask is one task of a TimedRun: the node it ran and when the parts of its
// attempts happened.
type TimedTask struct {
	ProjectName string
	SchemaName  string
	TableName   string
	// NodeType is the node's type in the run's release; empty when that release is not
	// stored.
	NodeType string
	// Attempts are the moments of the task's attempts, in attempt order; empty on a
	// task that never got one, such as one that inherited its node's success. The
	// telemetry of each holds only moments and the split of the runtime.
	Attempts []stages.Moments
}
