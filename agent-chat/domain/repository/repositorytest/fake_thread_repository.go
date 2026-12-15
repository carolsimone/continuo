package repositorytest

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/domain/repository"
)

// FakeThreadRepository is an in-memory repository.ThreadRepository for the
// session tests. RunThreadContract holds it to the Postgres adapter.
type FakeThreadRepository struct {
	mu      sync.Mutex
	threads map[uuid.UUID]*domain.Thread
	msgs    map[uuid.UUID][]domain.Message
	actions map[uuid.UUID]*domain.PendingAction
}

var _ repository.ThreadRepository = (*FakeThreadRepository)(nil)

// NewFakeThreadRepository returns an empty FakeThreadRepository.
func NewFakeThreadRepository() *FakeThreadRepository {
	return &FakeThreadRepository{
		threads: map[uuid.UUID]*domain.Thread{},
		msgs:    map[uuid.UUID][]domain.Message{},
		actions: map[uuid.UUID]*domain.PendingAction{},
	}
}

// CreateThread stores a new thread owned by userID.
func (f *FakeThreadRepository) CreateThread(_ context.Context, userID string) (*domain.Thread, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now().UTC()
	t := &domain.Thread{ID: uuid.New(), UserID: userID, CreatedAt: now, UpdatedAt: now}
	f.threads[t.ID] = t
	cp := *t
	return &cp, nil
}

// GetThread returns the thread when userID owns it, ErrNotFound otherwise.
func (f *FakeThreadRepository) GetThread(_ context.Context, id uuid.UUID, userID string) (*domain.Thread, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.threads[id]
	if !ok || t.UserID != userID {
		return nil, fmt.Errorf("get thread %s for user %s: %w", id, userID, repository.ErrNotFound)
	}
	cp := *t
	return &cp, nil
}

// AppendMessage stores the row with the thread's next seq and bumps the
// thread's updated time.
func (f *FakeThreadRepository) AppendMessage(_ context.Context, threadID uuid.UUID, role domain.Role, content domain.Content) (*domain.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m, err := domain.NewMessage(uuid.New(), threadID, len(f.msgs[threadID])+1, role, content, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	f.msgs[threadID] = append(f.msgs[threadID], *m)
	if t, ok := f.threads[threadID]; ok {
		t.UpdatedAt = m.CreatedAt
	}
	return m, nil
}

// ListMessages returns the thread's rows in seq order.
func (f *FakeThreadRepository) ListMessages(_ context.Context, threadID uuid.UUID) ([]domain.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]domain.Message{}, f.msgs[threadID]...), nil
}

// MarkRefused marks the thread's rows from fromSeq to toSeq as rows of a
// refused turn.
func (f *FakeThreadRepository) MarkRefused(_ context.Context, threadID uuid.UUID, fromSeq, toSeq int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.msgs[threadID] {
		if seq := f.msgs[threadID][i].Seq; seq >= fromSeq && seq <= toSeq {
			f.msgs[threadID][i].Refused = true
		}
	}
	return nil
}

// CreatePendingAction stores a copy of a.
func (f *FakeThreadRepository) CreatePendingAction(_ context.Context, a *domain.PendingAction) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *a
	f.actions[a.ID] = &cp
	return nil
}

// ResolvePendingAction moves a pending action to status, and returns
// ErrNotFound for an action that is missing or no longer pending.
func (f *FakeThreadRepository) ResolvePendingAction(_ context.Context, id uuid.UUID, status domain.ActionStatus) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.actions[id]
	if !ok || a.Status != domain.ActionPending {
		return fmt.Errorf("resolve pending action %s: %w", id, repository.ErrNotFound)
	}
	a.Status = status
	return nil
}

// GetPendingAction returns the thread's latest pending action whose approval
// window has not passed, ErrNotFound when there is none.
func (f *FakeThreadRepository) GetPendingAction(_ context.Context, threadID uuid.UUID) (*domain.PendingAction, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	var latest *domain.PendingAction
	for _, a := range f.actions {
		if a.ThreadID != threadID || a.Status != domain.ActionPending || !a.ExpiresAt.After(now) {
			continue
		}
		if latest == nil || a.CreatedAt.After(latest.CreatedAt) {
			latest = a
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("get pending action for thread %s: %w", threadID, repository.ErrNotFound)
	}
	cp := *latest
	return &cp, nil
}

// Action returns a copy of the pending action id in its current state, for a
// test to read how it was resolved; a missing action is the zero value.
func (f *FakeThreadRepository) Action(id uuid.UUID) domain.PendingAction {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.actions[id]; ok {
		return *a
	}
	return domain.PendingAction{}
}

// ListIdleThreads returns the threads updated before cutoff, oldest first, at
// most limit of them.
func (f *FakeThreadRepository) ListIdleThreads(_ context.Context, cutoff time.Time, limit int) ([]domain.Thread, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []domain.Thread
	for _, t := range f.threads {
		if t.UpdatedAt.Before(cutoff) {
			out = append(out, *t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UpdatedAt.Before(out[j].UpdatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// DeleteThread removes the thread with its rows and pending actions.
func (f *FakeThreadRepository) DeleteThread(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.threads, id)
	delete(f.msgs, id)
	for aid, a := range f.actions {
		if a.ThreadID == id {
			delete(f.actions, aid)
		}
	}
	return nil
}
