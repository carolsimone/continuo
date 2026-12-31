// Package projection holds read-only join shapes returned by query-side
// repositories. These are not aggregates and carry no invariants.
package projection

import (
	"time"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/google/uuid"
)

// NodeRun is one row in a node's execution history — the audit-loud projection
// of a (runs × tasks × task_attempts) join filtered by
// node identity (project_name, schema_name, table_name). Returned by the
// ListNodeTasks gRPC method.
//
// One NodeRun corresponds to one task row, not one scheduler run.
type NodeRun struct {
	ScheduleID     uuid.UUID
	ScheduleName   string
	Kind           string
	TerminalStatus string
	TaskID         uuid.UUID
	TaskStatus     run.TaskStatus
	// Attempt is the number of the task's current attempt, 0-based.
	Attempt   int
	ImageTag  string
	CreatedAt time.Time
	Operation string
	// PlanReason is why the planner added the task or chose its operation; empty for an
	// ordinary task.
	PlanReason string
	// ContentHash and NodeType are the node's content hash and type in the run's
	// release; both are empty when the run names no release.
	ContentHash string
	NodeType    string
	// WaitReason is what the pending task waits for besides its upstreams;
	// empty when it waits for nothing else. WaitingSince is when it began
	// waiting, nil without a reason.
	WaitReason   run.WaitReason
	WaitingSince *time.Time
	// WaitingOnRunID is the run whose task holds the node the task waits to
	// write, read from the node's lease when the history is read; nil when the
	// task waits for no lease or no task holds the node.
	WaitingOnRunID *uuid.UUID
	// Attempts are the task's attempts in attempt order, each as the run's own
	// attempts read it; empty on a task with no attempt yet.
	Attempts []TaskAttempt
	// BlockingObjects are the "schema.name" of each dependent of the seed that
	// its dependents check did not allow, on a seed task whose latest attempt failed
	// unowned_dependents; empty otherwise.
	BlockingObjects []string
}

// LatestAttempt is the task's latest attempt; nil on a task with no attempt
// yet.
func (r *NodeRun) LatestAttempt() *TaskAttempt {
	if len(r.Attempts) == 0 {
		return nil
	}
	return &r.Attempts[len(r.Attempts)-1]
}
