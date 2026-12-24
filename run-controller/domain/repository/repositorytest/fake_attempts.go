package repositorytest

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// AttemptKey names one attempt of a task.
type AttemptKey struct {
	TaskID uuid.UUID
	Number int32
}

// FakeAttempts keeps attempts in memory, as the attempt methods of a
// run.TaskCollection do: a task collection of a unit test embeds it. Its zero
// value holds no attempt. RunAttemptContract holds it to the Postgres task
// collection.
type FakeAttempts struct {
	rows map[AttemptKey]run.Attempt
}

// Attempt returns attempt number of the task as it was last stored, with the
// next check it was stored with, which LoadAttempt leaves out.
func (f *FakeAttempts) Attempt(taskID uuid.UUID, number int32) (run.Attempt, bool) {
	a, ok := f.rows[AttemptKey{taskID, number}]
	return withOwnTelemetry(a), ok
}

// Plant stores a as given, in place of any attempt stored under its key.
func (f *FakeAttempts) Plant(a run.Attempt) {
	if f.rows == nil {
		f.rows = map[AttemptKey]run.Attempt{}
	}
	f.rows[AttemptKey{a.TaskID, a.Number}] = withOwnTelemetry(a)
}

// Remove forgets attempt number of the task.
func (f *FakeAttempts) Remove(taskID uuid.UUID, number int32) {
	delete(f.rows, AttemptKey{taskID, number})
}

// LoadAttempt returns attempt number attempt of the task, without a next check:
// the stored one is not part of an attempt that is loaded.
func (f *FakeAttempts) LoadAttempt(_ context.Context, taskID uuid.UUID, attempt int32) (run.Attempt, bool, error) {
	a, ok := f.Attempt(taskID, attempt)
	a.NextCheckIn = 0
	return a, ok, nil
}

// SaveAttempt stores a, or replaces the stored attempt with its key. What the
// attempt's dispatch settled stays: when it was dispatched, its timeout, when
// its task was ready, and whether it keeps node telemetry at all.
func (f *FakeAttempts) SaveAttempt(_ context.Context, a run.Attempt, _ time.Time) error {
	stored, exists := f.Attempt(a.TaskID, a.Number)
	if exists {
		a.DispatchedAt = stored.DispatchedAt
	}
	a.Timeout = stored.Timeout
	switch {
	case stored.Telemetry == nil:
		a.Telemetry = nil
	case a.Telemetry == nil:
		a.Telemetry = stored.Telemetry
	default:
		a = withOwnTelemetry(a)
		a.Telemetry.TaskReadyAt = stored.Telemetry.TaskReadyAt
	}
	f.Plant(a)
	return nil
}

// AddAttempts stores attempts, and none of them when it already holds one with
// the key of any.
func (f *FakeAttempts) AddAttempts(_ context.Context, attempts []run.Attempt) error {
	for _, a := range attempts {
		if _, ok := f.rows[AttemptKey{a.TaskID, a.Number}]; ok {
			return fmt.Errorf("attempt %d of task %s is already stored", a.Number, a.TaskID)
		}
	}
	for _, a := range attempts {
		f.Plant(a)
	}
	return nil
}

// FailureReasons returns the failure reason of each failed attempt of the
// task, in attempt order; empty for one that names none.
func (f *FakeAttempts) FailureReasons(_ context.Context, taskID uuid.UUID) ([]model.FailureReason, error) {
	var failed []run.Attempt
	for key, a := range f.rows {
		if key.TaskID == taskID && a.Status == run.AttemptFailed {
			failed = append(failed, a)
		}
	}
	slices.SortFunc(failed, func(a, b run.Attempt) int { return cmp.Compare(a.Number, b.Number) })
	reasons := make([]model.FailureReason, len(failed))
	for i, a := range failed {
		if a.FailureReason != nil {
			reasons[i] = model.FailureReason(*a.FailureReason)
		}
	}
	return reasons, nil
}

// withOwnTelemetry is a with a copy of its node telemetry, so a change to one
// never reaches the other.
func withOwnTelemetry(a run.Attempt) run.Attempt {
	if a.Telemetry != nil {
		telemetry := *a.Telemetry
		a.Telemetry = &telemetry
	}
	return a
}
