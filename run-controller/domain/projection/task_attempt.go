package projection

import (
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TaskAttempt is one attempt of a task as run-controller stores it: one
// dispatch of the task's Kubernetes Job and what became of it, or the refusal
// of a task that was never dispatched. A fact not reported yet is nil.
type TaskAttempt struct {
	TaskID uuid.UUID
	// ProjectName is the project of the task.
	ProjectName string
	// Attempt is the 0-based attempt number.
	Attempt int
	JobName string
	// Status is dispatched, queued, running, succeeded, failed or stopped.
	Status string
	// Refused marks the attempt 0 of a task its run refused, which was never
	// dispatched.
	Refused bool
	// FailureClass and FailureReason say why the attempt failed; nil while
	// it has not failed.
	FailureClass  *string
	FailureReason *string
	ExitCode      *int
	// DispatchedAt is when run-controller dispatched the attempt, or refused it,
	// and EndRecordedAt when it recorded the attempt's end, nil until it ended;
	// both on its own clock.
	DispatchedAt  time.Time
	EndRecordedAt *time.Time
	// QueuedAt, StartedAt and FinishedAt are as execution-controller reported
	// them.
	QueuedAt   *time.Time
	StartedAt  *time.Time
	FinishedAt *time.Time
	// Telemetry is what the attempt keeps of its node telemetry; nil when it
	// keeps none.
	Telemetry        *run.AttemptTelemetry
	ExecutionSeconds *float64
	ErrorMessage     *string
	LogS3Key         *string
	RunResultsURI    *string
	// DependentsCheck is what the attempt's dependents check found in the
	// warehouse; nil when the attempt ran no dependents check.
	DependentsCheck *seedreload.Findings
}

// Moments is when the parts of the attempt happened, as far as run-controller was
// told: what its stages are worked out from.
func (a TaskAttempt) Moments() stages.Moments {
	m := stages.Moments{
		First: a.Attempt == 0, Telemetry: a.Telemetry, StartedAt: a.StartedAt, FinishedAt: a.FinishedAt,
		Status: run.AttemptStatus(a.Status), EndRecordedAt: a.EndRecordedAt,
	}
	if !a.Refused {
		m.DispatchedAt = &a.DispatchedAt
	}
	if a.FailureReason != nil {
		m.FailureReason = model.FailureReason(*a.FailureReason)
	}
	return m
}

// AttemptQueries is the query list of one attempt of a task, and what says what
// became of the list.
type AttemptQueries struct {
	Status run.AttemptStatus
	// Telemetry is what the attempt keeps of its node telemetry, nil when it keeps
	// none: Measured.QueryTotals say how many queries there are.
	Telemetry *run.AttemptTelemetry
	// Queries is the query list, in the order the queries were sent: all of them, or
	// the slowest when they are more than a list holds.
	Queries []model.ListedQuery
	// ListDeleted marks an attempt whose query list run-controller deleted
	// because of its age.
	ListDeleted bool
}
