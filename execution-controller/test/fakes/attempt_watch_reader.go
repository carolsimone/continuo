package fakes

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeAttemptWatchReader is a ports.AttemptWatchReader in memory: a test
// puts the attempts it reads. The Postgres reader
// (postgres.AttemptWatchReader) is held to the same contract
// (portstest.RunAttemptWatchReaderContract).
type FakeAttemptWatchReader struct {
	mu     sync.Mutex
	byTask map[model.TaskAttempt]uuid.UUID
	byID   map[uuid.UUID]model.WatchedAttempt
}

var _ ports.AttemptWatchReader = (*FakeAttemptWatchReader)(nil)

// NewFakeAttemptWatchReader returns a reader holding no attempt.
func NewFakeAttemptWatchReader() *FakeAttemptWatchReader {
	return &FakeAttemptWatchReader{byTask: map[model.TaskAttempt]uuid.UUID{}, byID: map[uuid.UUID]model.WatchedAttempt{}}
}

// Put makes a the production attempt number of task, or changes it.
func (r *FakeAttemptWatchReader) Put(_ *testing.T, taskID uuid.UUID, attempt int, a model.WatchedAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byTask[model.TaskAttempt{TaskID: taskID, Attempt: attempt}] = a.ID
	r.byID[a.ID] = a
}

// PutLegNode makes a the attempt of the node nodeID of a leg of the release
// check of releaseID, which has no task of its own: Attempt finds it, by its
// id.
func (r *FakeAttemptWatchReader) PutLegNode(_ *testing.T, _, _ string, a model.WatchedAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID[a.ID] = a
}

// Set changes the attempt a.ID.
func (r *FakeAttemptWatchReader) Set(a model.WatchedAttempt) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.byID[a.ID] = a
}

func (r *FakeAttemptWatchReader) ProductionAttempt(_ context.Context, taskID uuid.UUID, attempt int) (model.WatchedAttempt, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	id, ok := r.byTask[model.TaskAttempt{TaskID: taskID, Attempt: attempt}]
	if !ok {
		return model.WatchedAttempt{}, false, nil
	}
	return r.byID[id], true, nil
}

func (r *FakeAttemptWatchReader) ProductionAttempts(_ context.Context, tenantID string, named []model.TaskAttempt) (map[model.TaskAttempt]uuid.UUID, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[model.TaskAttempt]uuid.UUID{}
	for _, n := range named {
		if id, ok := r.byTask[n]; ok && r.byID[id].TenantID == tenantID {
			out[n] = id
		}
	}
	return out, nil
}

func (r *FakeAttemptWatchReader) Attempt(_ context.Context, id uuid.UUID) (model.WatchedAttempt, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.byID[id]
	return a, ok, nil
}
