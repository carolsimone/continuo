package run

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// DomainEvent is the marker interface for every event a Run aggregate records
// during mutation. The OutboxPublisher adapter dispatches on the concrete type
// to derive stream name, event_type, wire-format payload, and retry budget.
//
// The marker method runDomainEvent() is unexported so external packages cannot
// add their own events.
type DomainEvent interface {
	runDomainEvent()
	RunID() uuid.UUID
}

// RunFinalized is recorded by Run.RecordAttemptReport when every task of the
// run has ended, by Run.Start when the plan holds no pending task, by
// Run.Cancel of a run with nothing in flight, by Run.FailStalled and by
// Run.MarkDispatchTerminal. It maps to no stream: the run's terminal status is
// its row.
type RunFinalized struct {
	ID      uuid.UUID
	Name    string
	Outcome RunStatus
}

func (RunFinalized) runDomainEvent()    {}
func (e RunFinalized) RunID() uuid.UUID { return e.ID }

// RunCancelled is the cancel of a run: who cancelled it, why, and the
// attempts run-controller still waits for. Run.Cancel records it naming no attempt;
// StopQuestion.Cancel re-sends it naming each attempt asked to stop that has
// not answered. Translated to run.cancelled:v1.
type RunCancelled struct {
	ID                 uuid.UUID
	TenantID           string
	Name               string
	By                 string
	CancellationReason string
	Attempts           []CancelledAttempt
}

// CancelledAttempt is one attempt a cancel names: its task, its number, the
// Kubernetes Job that runs it, and how long its container may run, the
// timeout its dispatch carried (Attempt.Timeout, zero when the attempt stores
// none), from which execution-controller tells when no pod of an attempt it
// holds no record of can still run.
type CancelledAttempt struct {
	TaskID  uuid.UUID
	Attempt int32
	JobName string
	Timeout time.Duration
}

func (RunCancelled) runDomainEvent()    {}
func (e RunCancelled) RunID() uuid.UUID { return e.ID }

// TaskDispatched is recorded for each attempt of a task run-controller dispatches: by
// Run.Start for each ready task, by Run.RecordAttemptReport for each task a
// success makes ready and for the next attempt of a task a retryable failure
// leaves with retries left. The attempt reconcile produces one too, through
// Question.Dispatch, each time run-controller asks about an attempt that has gone
// quiet: it carries the status run-controller knows the attempt in, and the attempt's
// next question waits for the next window. It carries the run, the task and
// the attempt's number, run-controller's view of the attempt (KnownStatus: dispatched
// until execution-controller acknowledged it), the node it builds as the run's
// release holds it, the attempt's Kubernetes Job name, how long the attempt's
// container may run, and the task's DispatchSpec: the dbt verb, why the plan
// chose it, a seed's dependents check and whether its load overrides the
// seed's full refresh setting. Every dispatch of a task carries the spec
// its row stores. TenantID is the tenant of the run, which the event's outbox
// row stores. ReleaseID, TaskReadyAt and DispatchedAt are for the attempt's
// node telemetry, the same on every dispatch of the attempt. No retry budget
// travels: run-controller decides every retry.
type TaskDispatched struct {
	ID           uuid.UUID
	TenantID     string
	ScheduleName string
	TaskID       uuid.UUID
	Attempt      int32
	KnownStatus  AttemptStatus
	Node         topology.Node
	JobName      string
	Operation    model.Operation
	Timeout      time.Duration
	// Reason is the task's plan reason; empty when its plan stated none.
	Reason string
	// DependentsCheck is the seed's dependents check; nil on every other task.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false; false on every other task.
	OverridesFullRefreshSetting bool
	// MemoryKills is how many attempts of the task before this one were killed at
	// their memory limit (MemoryKills); the worker doubles the attempt's memory
	// once for each.
	MemoryKills int32
	// ReleaseID is the release the run runs on.
	ReleaseID string
	// TaskReadyAt is when the attempt's task was ready to be dispatched, nil
	// when the attempt has no continuo lease wait (AttemptTelemetry.TaskReadyAt).
	TaskReadyAt *time.Time
	// DispatchedAt is when the attempt was dispatched (Attempt.DispatchedAt).
	DispatchedAt time.Time
}

func (TaskDispatched) runDomainEvent()    {}
func (e TaskDispatched) RunID() uuid.UUID { return e.ID }

// TaskRefused is recorded by Run.Start for each task its plan refused: the
// task never starts a container, so it is stored failed, with an attempt 0
// that names Reason and carries Detail as its error message. It names the run,
// the task, its node and the operation the task would have applied. It maps to
// no stream: the task's row and its attempt hold the refusal.
type TaskRefused struct {
	ID        uuid.UUID
	TenantID  string
	TaskID    uuid.UUID
	Key       topology.NodeKey
	Operation model.Operation
	Reason    model.FailureReason
	Detail    string
}

func (TaskRefused) runDomainEvent()    {}
func (e TaskRefused) RunID() uuid.UUID { return e.ID }

// RunDispatchTerminal is recorded by Run.MarkDispatchTerminal next to the
// RunFinalized that carries the outcome (skipped for a benign no_tests
// dispatch, otherwise failed). It names why the dispatch ended the run. It maps
// to no stream and no column: the activation handler logs its Reason at WARN.
type RunDispatchTerminal struct {
	ID     uuid.UUID
	Name   string
	Reason string
}

func (RunDispatchTerminal) runDomainEvent()    {}
func (e RunDispatchTerminal) RunID() uuid.UUID { return e.ID }
