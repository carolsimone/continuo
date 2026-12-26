package runreads

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
	"github.com/carolsimone/continuo/run-controller/service/ports"
)

// Attempts reads the attempts of the tasks of a tenant's run, and where the time
// of each went.
type Attempts struct {
	attempts repository.TaskAttemptReader
	clock    ports.Clock
}

// NewAttempts returns an Attempts over attempts, which measures how long the
// attempts still going on have lasted on clock.
func NewAttempts(attempts repository.TaskAttemptReader, clock ports.Clock) *Attempts {
	return &Attempts{attempts: attempts, clock: clock}
}

// Attempt is one attempt and where its time went: its stages when it was read,
// in the order they happened, and the whole time they are parts of. An attempt
// that was refused has neither.
type Attempt struct {
	projection.TaskAttempt
	Stages []stages.Stage
	Whole  time.Duration
}

// wholeIsKnown reports whether Whole is all of the attempt's time. It is not when
// nobody told how long the attempt waited for its node's lease, or when it ended.
func (a Attempt) wholeIsKnown() bool {
	return a.EndRecordedAt != nil && !slices.ContainsFunc(a.Stages, func(s stages.Stage) bool {
		return s.Name == model.AttemptStageContinuoLeaseWait && s.State == model.AttemptStageStateUnknown
	})
}

// ListRunAttempts returns one page of the attempts of tenantID's run runID,
// only taskID's when it is not nil, and how many attempts match. A page size
// below 1 becomes DefaultPageSize, one above MaxPageSize becomes MaxPageSize,
// and a negative offset becomes 0. A run the tenant does not have has no
// attempts.
func (a *Attempts) ListRunAttempts(ctx context.Context, tenantID string, runID uuid.UUID, taskID *uuid.UUID, pageSize, pageOffset int) ([]Attempt, int, error) {
	if pageSize < 1 {
		pageSize = DefaultPageSize
	}
	pageSize = min(pageSize, MaxPageSize)
	pageOffset = max(pageOffset, 0)
	stored, total, err := a.attempts.ListRunAttempts(ctx, tenantID, runID, taskID, pageSize, pageOffset)
	if err != nil {
		return nil, 0, err
	}
	return withStages(stored, a.clock.Now()), total, nil
}

// withStages is each stored attempt with where its time went, read at now.
func withStages(stored []projection.TaskAttempt, now time.Time) []Attempt {
	out := make([]Attempt, len(stored))
	for i, s := range stored {
		out[i].TaskAttempt = s
		out[i].Stages, out[i].Whole = stages.Of(momentsOf(s), now)
	}
	return out
}

// momentsOf is when the parts of a happened, as far as run-controller was told.
func momentsOf(a projection.TaskAttempt) stages.Moments {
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
