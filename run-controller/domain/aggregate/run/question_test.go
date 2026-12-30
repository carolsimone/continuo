package run

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

// A question is the attempt's dispatch again, its known status the one run-controller
// holds, its timeout its node's; the next one waits for the next window.
func TestQuestion_DispatchCarriesTheKnownStatusAndTheNextWindow(t *testing.T) {
	declared := 5400
	q := Question{RunID: uuid.New(), ScheduleName: "daily", TaskID: uuid.New(), Attempt: 1, Status: AttemptDispatched,
		ChecksSent: 1, JobName: "svc-sch-tbl-7f3e1a2b-r1", Node: topology.Node{Key: "sch.tbl", TimeoutSeconds: &declared},
		Spec: DispatchSpec{Operation: model.OperationRun}, MemoryKills: 1}

	d, next := q.Dispatch(TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour})

	assert.Equal(t, TaskDispatched{ID: q.RunID, ScheduleName: "daily", TaskID: q.TaskID, Attempt: 1, KnownStatus: AttemptDispatched,
		Node: q.Node, JobName: q.JobName, Operation: model.OperationRun, Timeout: 90 * time.Minute, MemoryKills: 1}, d)
	assert.Equal(t, 20*time.Minute, next, "the second question about an unacknowledged attempt waits 20 minutes for the third")

	q.Status, q.ChecksSent = AttemptRunning, 4
	d, next = q.Dispatch(TaskDefaults{Timeout: 24 * time.Hour})
	assert.Equal(t, AttemptRunning, d.KnownStatus)
	assert.Equal(t, 30*time.Minute, next)
}

// A question about a seed's attempt carries the task's own operation, plan
// reason and dependents check, as the attempt's first dispatch did.
func TestQuestion_DispatchKeepsTheTasksDispatchSpec(t *testing.T) {
	spec := DispatchSpec{Operation: model.OperationFullRefresh, Reason: "columns changed",
		DependentsCheck: &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
			Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}, Acknowledged: []string{}}}

	d, _ := Question{RunID: uuid.New(), TaskID: uuid.New(), Attempt: 1, Status: AttemptDispatched, Spec: spec}.
		Dispatch(TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour})

	assert.Equal(t, spec.Operation, d.Operation)
	assert.Equal(t, spec.Reason, d.Reason)
	assert.Equal(t, spec.DependentsCheck, d.DependentsCheck)
}

// A stop question is the run's cancel again, naming every attempt run-controller still
// waits for, each with the timeout its dispatch carried, which the attempt
// stores; an attempt that stores none names none.
func TestStopQuestion_CancelNamesEveryAttemptWithItsTimeout(t *testing.T) {
	a, b := uuid.New(), uuid.New()
	q := StopQuestion{RunID: uuid.New(), ScheduleName: "daily", CancelledBy: "alice", Reason: "bad data", Attempts: []StopTarget{
		{TaskID: a, Attempt: 0, JobName: "service-1-e2e-schema-table-a-7f3e1a2b", ChecksSent: 1, Timeout: 90 * time.Minute},
		{TaskID: b, Attempt: 1, JobName: "service-1-e2e-schema-table-b-7f3e1a2b-r1", ChecksSent: 1},
	}}

	assert.Equal(t, RunCancelled{ID: q.RunID, Name: "daily", By: "alice", CancellationReason: "bad data", Attempts: []CancelledAttempt{
		{TaskID: a, Attempt: 0, JobName: "service-1-e2e-schema-table-a-7f3e1a2b", Timeout: 90 * time.Minute},
		{TaskID: b, Attempt: 1, JobName: "service-1-e2e-schema-table-b-7f3e1a2b-r1"},
	}}, q.Cancel())
}

// A question about an attempt carries the timeout the attempt stores, the one
// its first dispatch carried, whatever its node or the install's default says
// now; an attempt that stores none is asked about with its node's timeout,
// else the default.
func TestQuestion_DispatchCarriesTheTimeoutTheAttemptStores(t *testing.T) {
	declared := 3600
	node := topology.Node{TimeoutSeconds: &declared}
	defaults := TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour}

	stored, _ := Question{RunID: uuid.New(), TaskID: uuid.New(), Status: AttemptQueued, Node: node, Timeout: 90 * time.Minute}.Dispatch(defaults)
	none, _ := Question{RunID: uuid.New(), TaskID: uuid.New(), Status: AttemptQueued, Node: node}.Dispatch(defaults)

	assert.Equal(t, 90*time.Minute, stored.Timeout)
	assert.Equal(t, time.Hour, none.Timeout)
}

// A question about the attempt of a load that overrides the seed's full
// refresh setting carries the override, as the attempt's first dispatch did.
func TestQuestion_DispatchKeepsTheOverrideOfTheFullRefreshSetting(t *testing.T) {
	spec := DispatchSpec{Operation: model.OperationRun, OverridesFullRefreshSetting: true}

	d, _ := Question{RunID: uuid.New(), TaskID: uuid.New(), Attempt: 1, Status: AttemptDispatched, Spec: spec}.
		Dispatch(TaskDefaults{MaxRetries: 2, Timeout: 24 * time.Hour})

	assert.True(t, d.OverridesFullRefreshSetting)
}

// A question can be the dispatch that creates the attempt, when
// execution-controller holds no record of it, so it names the release and the
// moments the attempt's first dispatch did: when the attempt was dispatched,
// never when it was asked about.
func TestQuestion_DispatchKeepsTheReleaseAndTheMomentsOfTheFirstDispatch(t *testing.T) {
	ready := time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)
	dispatched := ready.Add(3 * time.Second)

	d, _ := Question{RunID: uuid.New(), TaskID: uuid.New(), Status: AttemptDispatched, ReleaseID: "R5",
		TaskReadyAt: &ready, DispatchedAt: dispatched}.Dispatch(TaskDefaults{Timeout: 24 * time.Hour})

	assert.Equal(t, "R5", d.ReleaseID)
	assert.Equal(t, &ready, d.TaskReadyAt)
	assert.Equal(t, dispatched, d.DispatchedAt)
}
