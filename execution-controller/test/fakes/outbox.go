package fakes

import (
	"context"
	"fmt"
	"sync"
	"time"

	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
)

var _ pkgoutbox.Repository = (*FakeOutboxRepository)(nil)

// FakeOutboxRepository is an in-memory pkgoutbox.Repository. It keeps every
// entry Create is given, as pkg/outbox's Postgres repository keeps its rows,
// and Entries returns them, so a test reads what the code under test wrote.
// outboxtest.RunRepositoryContract holds it, Entries included, to the Postgres
// repository. The zero value is an empty outbox.
type FakeOutboxRepository struct {
	mu      sync.Mutex
	entries []*pkgoutbox.Entry
	stamped time.Time
}

// Create stores a copy of entry. Like the Postgres repository it gives an entry
// without an id a new one, stamps CreatedAt with a time later than every
// earlier Create's, makes an entry without a status pending, and refuses an id
// it already holds.
func (f *FakeOutboxRepository) Create(_ context.Context, entry *pkgoutbox.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if entry.ID == uuid.Nil {
		entry.ID = uuid.New()
	}
	if f.find(entry.ID) != nil {
		return fmt.Errorf("outbox entry %s is already stored", entry.ID)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	if !now.After(f.stamped) {
		now = f.stamped.Add(time.Microsecond)
	}
	f.stamped = now
	entry.CreatedAt = now
	if entry.Status == "" {
		entry.Status = "pending"
	}
	stored := copyEntry(entry)
	stored.ProcessedAt, stored.ErrorMessage, stored.NextAttemptAt = nil, nil, nil
	f.entries = append(f.entries, stored)
	return nil
}

// GetPendingBatch returns copies of the first limit entries still pending, in
// the order they were created.
func (f *FakeOutboxRepository) GetPendingBatch(_ context.Context, limit int) ([]*pkgoutbox.Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	batch := []*pkgoutbox.Entry{}
	for _, e := range f.entries {
		if len(batch) == limit {
			break
		}
		if e.Status == "pending" || e.Status == "scheduled" {
			batch = append(batch, copyEntry(e))
		}
	}
	return batch, nil
}

// MarkProcessed marks the entry processed; an id it does not hold is an error.
func (f *FakeOutboxRepository) MarkProcessed(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.find(id)
	if e == nil {
		return fmt.Errorf("outbox entry %s not found", id)
	}
	markProcessed(e)
	return nil
}

// MarkProcessedBatch marks every entry of ids processed, leaving out an id it
// does not hold.
func (f *FakeOutboxRepository) MarkProcessedBatch(_ context.Context, ids []uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, id := range ids {
		if e := f.find(id); e != nil {
			markProcessed(e)
		}
	}
	return nil
}

// MarkFailed marks the entry failed with errorMessage; an id it does not hold
// is an error.
func (f *FakeOutboxRepository) MarkFailed(_ context.Context, id uuid.UUID, errorMessage string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.find(id)
	if e == nil {
		return fmt.Errorf("outbox entry %s not found", id)
	}
	e.Status = "failed"
	e.ErrorMessage = &errorMessage
	return nil
}

// IncrementRetry counts one more retry on the entry; an id it does not hold is
// an error.
func (f *FakeOutboxRepository) IncrementRetry(_ context.Context, id uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e := f.find(id)
	if e == nil {
		return fmt.Errorf("outbox entry %s not found", id)
	}
	e.RetryCount++
	return nil
}

// Entries returns a copy of every entry the outbox holds, whatever its status,
// in the order they were created.
func (f *FakeOutboxRepository) Entries() []*pkgoutbox.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pkgoutbox.Entry, 0, len(f.entries))
	for _, e := range f.entries {
		out = append(out, copyEntry(e))
	}
	return out
}

// find returns the stored entry of id, or nil when there is none.
func (f *FakeOutboxRepository) find(id uuid.UUID) *pkgoutbox.Entry {
	for _, e := range f.entries {
		if e.ID == id {
			return e
		}
	}
	return nil
}

func markProcessed(e *pkgoutbox.Entry) {
	now := time.Now().UTC()
	e.Status = "processed"
	e.ProcessedAt = &now
}

// copyEntry returns a copy of e that shares no memory with it.
func copyEntry(e *pkgoutbox.Entry) *pkgoutbox.Entry {
	c := *e
	c.Payload = append([]byte(nil), e.Payload...)
	c.MessageProcessingID = copyOf(e.MessageProcessingID)
	c.ProcessedAt = copyOf(e.ProcessedAt)
	c.ErrorMessage = copyOf(e.ErrorMessage)
	c.NextAttemptAt = copyOf(e.NextAttemptAt)
	return &c
}

func copyOf[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
