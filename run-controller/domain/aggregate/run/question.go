package run

import (
	"time"

	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// Question is an attempt run-controller asks execution-controller about because
// nothing was heard of it within its window: the attempt, its status as
// run-controller last knew it, how often it has been asked about, and what its
// dispatch carries, Spec as its task stores it.
type Question struct {
	RunID        uuid.UUID
	TenantID     string
	ScheduleName string
	TaskID       uuid.UUID
	Attempt      int32
	Status       AttemptStatus
	ChecksSent   int
	JobName      string
	Node         topology.Node
	Spec         DispatchSpec
	// MemoryKills is how many attempts of the task before this one were killed at
	// their memory limit, as the attempt's first dispatch carried it.
	MemoryKills int32
	// Timeout is the timeout the attempt stores (Attempt.Timeout), zero when
	// it stores none.
	Timeout time.Duration
	// ReleaseID is the release the attempt's run runs on, TaskReadyAt when its
	// task was ready to be dispatched (AttemptTelemetry.TaskReadyAt) and
	// DispatchedAt when the attempt was dispatched.
	ReleaseID    string
	TaskReadyAt  *time.Time
	DispatchedAt time.Time
}

// Dispatch is the question as a dispatch of the attempt, its known status the
// attempt's, and how long from now the attempt is asked about again.
// execution-controller answers it with the attempt's latest report, and
// creates the attempt only when it holds no record of it and run-controller still
// knows it as dispatched.
func (q Question) Dispatch(d TaskDefaults) (TaskDispatched, time.Duration) {
	return TaskDispatched{
		ID:              q.RunID,
		TenantID:        q.TenantID,
		ScheduleName:    q.ScheduleName,
		TaskID:          q.TaskID,
		Attempt:         q.Attempt,
		KnownStatus:     q.Status,
		Node:            q.Node,
		JobName:         q.JobName,
		Operation:       q.Spec.Operation,
		Reason:          q.Spec.Reason,
		DependentsCheck: q.Spec.DependentsCheck,
		Timeout:         q.timeout(d),

		OverridesFullRefreshSetting: q.Spec.OverridesFullRefreshSetting,
		MemoryKills:                 q.MemoryKills,

		ReleaseID:    q.ReleaseID,
		TaskReadyAt:  q.TaskReadyAt,
		DispatchedAt: q.DispatchedAt,
	}, NextCheckAfter(q.Status, q.ChecksSent+1)
}

// timeout is the timeout the question's dispatch carries: the one the attempt
// stores, the one its first dispatch carried; for an attempt that stores
// none, its node's, else d's.
func (q Question) timeout(d TaskDefaults) time.Duration {
	if q.Timeout > 0 {
		return q.Timeout
	}
	return TaskTimeout(q.Node, d)
}

// StopQuestion is the cancel of a cancelling run run-controller sends again because
// attempts it asked to stop have not answered within their window: the run,
// who cancelled it and why, and those attempts.
type StopQuestion struct {
	RunID        uuid.UUID
	TenantID     string
	ScheduleName string
	CancelledBy  string
	Reason       string
	// CancelledAt is when the run was cancelled.
	CancelledAt time.Time
	Attempts    []StopTarget
}

// Cancel is the question as the run's cancel, naming every attempt it waits
// for with the timeout it stores, the one its dispatch carried (none for an
// attempt that stores none). execution-controller answers each with the
// attempt's stopped report once no pod of it can run again.
func (q StopQuestion) Cancel() RunCancelled {
	attempts := make([]CancelledAttempt, len(q.Attempts))
	for i, t := range q.Attempts {
		attempts[i] = CancelledAttempt{TaskID: t.TaskID, Attempt: t.Attempt, JobName: t.JobName, Timeout: t.Timeout}
	}
	return RunCancelled{
		ID:                 q.RunID,
		TenantID:           q.TenantID,
		Name:               q.ScheduleName,
		By:                 q.CancelledBy,
		CancellationReason: q.Reason,
		Attempts:           attempts,
	}
}
