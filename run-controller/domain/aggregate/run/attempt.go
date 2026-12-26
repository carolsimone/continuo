package run

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/google/uuid"
)

// AttemptStatus is the lifecycle status of one execution attempt of a task:
// a value of the contract's attempt_status vocabulary, which the two task
// streams carry.
type AttemptStatus string

const (
	AttemptDispatched = AttemptStatus(model.AttemptStatusDispatched)
	AttemptQueued     = AttemptStatus(model.AttemptStatusQueued)
	AttemptRunning    = AttemptStatus(model.AttemptStatusRunning)
	AttemptSucceeded  = AttemptStatus(model.AttemptStatusSucceeded)
	AttemptFailed     = AttemptStatus(model.AttemptStatusFailed)
	// AttemptStopped is an attempt that was stopped on request: its run was
	// cancelled and no pod of it can run again.
	AttemptStopped = AttemptStatus(model.AttemptStatusStopped)
)

// Rank orders the statuses along an attempt's life: dispatched 0, queued 1,
// running 2, any final status 3. An unknown status ranks -1.
func (s AttemptStatus) Rank() int {
	switch s {
	case AttemptDispatched:
		return 0
	case AttemptQueued:
		return 1
	case AttemptRunning:
		return 2
	case AttemptSucceeded, AttemptFailed, AttemptStopped:
		return 3
	}
	return -1
}

// IsFinal reports whether the attempt has ended.
func (s AttemptStatus) IsFinal() bool { return s.Rank() == 3 }

// Attempt is one execution of a task: the Kubernetes Job that ran it, how it
// ended and what it reported. A task that retries has one Attempt per try,
// numbered from 0.
type Attempt struct {
	TaskID  uuid.UUID
	Number  int32
	JobName string
	Status  AttemptStatus

	FailureClass  *string
	FailureReason *string

	// DispatchedAt is when the attempt was dispatched, on run-controller's
	// clock: attempt 0 takes the task's dispatch time, a retry the time of the
	// report that failed the attempt before it, and the attempt 0 a refusal
	// stores, never dispatched, the time of the refusal. Every new attempt
	// carries it; the database stamps none.
	DispatchedAt *time.Time
	QueuedAt     *time.Time
	StartedAt    *time.Time
	FinishedAt   *time.Time

	// Telemetry is what the attempt keeps of its node telemetry beside the times
	// above. Every attempt that is dispatched keeps one; nil when it keeps none:
	// it was refused, or dispatched before run-controller kept it.
	Telemetry *AttemptTelemetry

	ExecutionSeconds *float64
	ExitCode         *int32

	ErrorMessage     *string
	LogS3Key         *string
	RunResultsURI    *string
	ParseCache       *string
	ParseCacheReason *string
	// DependentsCheck is what the dependents check of a seed's load found in the
	// warehouse; nil when the attempt reported none.
	DependentsCheck *seedreload.Findings

	// NextCheckIn is how long after the save, on run-controller's clock,
	// run-controller next asks execution-controller about the attempt; zero
	// when saving it leaves the stored next check as it is. A final attempt is
	// never asked about.
	NextCheckIn time.Duration

	// Timeout is how long the attempt's container may run, decided once, at
	// its dispatch (TaskTimeout), and stored with it, so every later message
	// about the attempt (a question, a cancel sent again) carries the timeout
	// its Job was given, whatever its node or the install's default says by
	// then. Zero on an attempt that stores none.
	Timeout time.Duration
}

// Advance moves the status to s only when s ranks higher than the current one,
// so a late or replayed report never walks an attempt backwards. It reports
// whether the status changed.
func (a *Attempt) Advance(s AttemptStatus) bool {
	if s.Rank() <= a.Status.Rank() {
		return false
	}
	a.Status = s
	return true
}
