package run

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// Task is a child entity of a Run. Fields mirror the columns of tasks.
// Construction goes through NewTask / NewInheritedTask; mutation goes through
// the Run aggregate's methods (Run is the consistency boundary).
type Task struct {
	TaskID              uuid.UUID
	ScheduleID          uuid.UUID
	CreatedAt           time.Time
	ProjectName         string
	SchemaName          string
	TableName           string
	NodeKey             topology.NodeKey
	JobName             string
	Status              TaskStatus
	Attempt             int
	MaxRetries          int
	CancelledAt         *time.Time
	CancelledBy         *string
	ImageTag            string
	InheritedFromTaskID *uuid.UUID
	Operation           model.Operation
	// PlanReason says why the task runs with its operation; empty when its
	// plan stated none.
	PlanReason string
	// DependentsCheck is the check a seed's pod runs before a load that
	// creates its table again; nil on every other task.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true on the task of a seed whose load
	// creates its table again although its +full_refresh: false keeps it on every
	// other load: an operator's full refresh. False on every other task.
	OverridesFullRefreshSetting bool
	// RebuildOf is the seed, or the Python node that replaces its table, whose
	// task creates its table again, so this task rebuilds its relation: the
	// smallest key when the run has several of them above it; empty on every
	// other task.
	RebuildOf topology.NodeKey
	// DispatchedAt is when the task's dispatch was written; nil until then,
	// and always nil on an inherited task, which is never dispatched.
	DispatchedAt *time.Time
}

// Spec is what every dispatch of t carries: its operation, plan reason,
// dependents check and whether it overrides the seed's full refresh setting.
func (t Task) Spec() DispatchSpec {
	return DispatchSpec{Operation: t.Operation, Reason: t.PlanReason, DependentsCheck: t.DependentsCheck,
		OverridesFullRefreshSetting: t.OverridesFullRefreshSetting}
}

// Node returns the (project, schema, table) triple identifying which model
// this task targets.
func (t Task) Node() NodeID {
	return NodeID{ProjectName: t.ProjectName, SchemaName: t.SchemaName, TableName: t.TableName}
}
