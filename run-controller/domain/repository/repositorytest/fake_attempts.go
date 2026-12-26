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
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// AttemptKey names one attempt of a task.
type AttemptKey struct {
	TaskID uuid.UUID
	Number int32
}

// FakeAttempts keeps attempts in memory, as the attempt methods of a
// run.TaskCollection do, with the read and the deletion of their query lists: a
// task collection of a unit test embeds it. Its zero value holds no attempt.
// RunAttemptContract holds it to the Postgres adapters.
type FakeAttempts struct {
	// TenantID is the tenant whose attempts these are: GetAttemptQueries finds
	// them for no other.
	TenantID string
	rows     map[AttemptKey]storedAttempt
}

var (
	_ repository.QueryListReader     = (*FakeAttempts)(nil)
	_ repository.QueryListRepository = (*FakeAttempts)(nil)
)

// storedAttempt is an attempt without its query list, and the list: when it was
// stored, zero on an attempt that never had one, and whether it was deleted since.
type storedAttempt struct {
	run.Attempt
	queries      []model.ListedQuery
	listStoredAt time.Time
	listDeleted  bool
}

// Tenant is the tenant whose attempts these are.
func (f *FakeAttempts) Tenant() string { return f.TenantID }

// Attempt returns attempt number of the task as it was last stored, with the
// next check it was stored with, which LoadAttempt leaves out.
func (f *FakeAttempts) Attempt(taskID uuid.UUID, number int32) (run.Attempt, bool) {
	stored, ok := f.rows[AttemptKey{taskID, number}]
	return withOwnTelemetry(stored.Attempt), ok
}

// Plant stores a as given, in place of any attempt stored under its key.
func (f *FakeAttempts) Plant(a run.Attempt) { f.store(storedAttempt{Attempt: a}) }

func (f *FakeAttempts) store(s storedAttempt) {
	if f.rows == nil {
		f.rows = map[AttemptKey]storedAttempt{}
	}
	s.Attempt = withOwnTelemetry(s.Attempt)
	f.rows[AttemptKey{s.TaskID, s.Number}] = s
}

// Remove forgets attempt number of the task.
func (f *FakeAttempts) Remove(taskID uuid.UUID, number int32) {
	delete(f.rows, AttemptKey{taskID, number})
}

// LoadAttempt returns attempt number attempt of the task, without a next check
// and without its query list: the stored ones are not part of an attempt that is
// loaded.
func (f *FakeAttempts) LoadAttempt(_ context.Context, taskID uuid.UUID, attempt int32) (run.Attempt, bool, error) {
	a, ok := f.Attempt(taskID, attempt)
	a.NextCheckIn = 0
	return a, ok, nil
}

// SaveAttempt stores a, or replaces the stored attempt with its key. What the
// attempt's dispatch settled stays: when it was dispatched, its timeout, when
// its task was ready, and whether it keeps node telemetry at all. So does the
// first query list it is saved with, stored at savedAt.
func (f *FakeAttempts) SaveAttempt(_ context.Context, a run.Attempt, savedAt time.Time) error {
	stored, exists := f.rows[AttemptKey{a.TaskID, a.Number}]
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
		if queries := a.Telemetry.Measured.Queries; len(queries) > 0 && stored.listStoredAt.IsZero() {
			stored.queries, stored.listStoredAt = slices.Clone(queries), savedAt
		}
		a.Telemetry.Measured.Queries = nil
	}
	stored.Attempt = a
	f.store(stored)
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
			failed = append(failed, a.Attempt)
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

// GetAttemptQueries returns the query list of attempt number attempt of the task.
func (f *FakeAttempts) GetAttemptQueries(_ context.Context, tenantID string, taskID uuid.UUID, attempt int32) (projection.AttemptQueries, error) {
	stored, ok := f.rows[AttemptKey{taskID, attempt}]
	if !ok || tenantID != f.TenantID {
		return projection.AttemptQueries{}, repository.ErrAttemptNotFound
	}
	a := withOwnTelemetry(stored.Attempt)
	return projection.AttemptQueries{
		Status: a.Status, Telemetry: a.Telemetry, Queries: slices.Clone(stored.queries), ListDeleted: stored.listDeleted,
	}, nil
}

// DeleteStoredBefore deletes up to limit of the query lists stored before
// storedBefore, the oldest first.
func (f *FakeAttempts) DeleteStoredBefore(_ context.Context, storedBefore time.Time, limit int) (int64, error) {
	var old []storedAttempt
	for _, s := range f.rows {
		if !s.listStoredAt.IsZero() && !s.listDeleted && s.listStoredAt.Before(storedBefore) {
			old = append(old, s)
		}
	}
	slices.SortFunc(old, func(a, b storedAttempt) int { return a.listStoredAt.Compare(b.listStoredAt) })
	old = old[:min(limit, len(old))]
	for _, s := range old {
		s.queries, s.listDeleted = nil, true
		f.store(s)
	}
	return int64(len(old)), nil
}

// withOwnTelemetry is a with a copy of its node telemetry, so a change to one
// never reaches the other.
func withOwnTelemetry(a run.Attempt) run.Attempt {
	if a.Telemetry != nil {
		telemetry := *a.Telemetry
		telemetry.Measured.QueryTotals = slices.Clone(telemetry.Measured.QueryTotals)
		a.Telemetry = &telemetry
	}
	return a
}
