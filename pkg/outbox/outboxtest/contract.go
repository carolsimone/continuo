// Package outboxtest holds the contract suite of outbox.Repository, so an
// in-memory fake and the Postgres repository are held to the same behaviour by
// the same assertions.
package outboxtest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
)

// Store is an outbox.Repository with a way to read every entry it holds, as
// a test reads what the code under test wrote.
type Store interface {
	outbox.Repository
	// Entries returns every entry the outbox holds, whatever its status, in
	// the order they were created.
	Entries() []*outbox.Entry
}

// RunRepositoryContract holds the store newStore builds to the behaviour every
// outbox.Repository shares. Each test gets a store of its own from newStore,
// over an outbox that holds no row, with a transaction open for
// GetPendingBatch's row locks; whatever the test writes is gone when it ends.
func RunRepositoryContract(t *testing.T, newStore func(t *testing.T) Store) {
	t.Helper()
	ctx := context.Background()
	entry := func() *outbox.Entry {
		return &outbox.Entry{
			AggregateType: "task",
			AggregateID:   uuid.New(),
			EventType:     "contract.event",
			Payload:       []byte(`{"contract":true,"n":1}`),
			StreamName:    streams.TaskStatusUpdatedV1,
		}
	}
	pendingIDs := func(t *testing.T, repo outbox.Repository) []uuid.UUID {
		t.Helper()
		batch, err := repo.GetPendingBatch(ctx, 100)
		require.NoError(t, err)
		ids := make([]uuid.UUID, 0, len(batch))
		for _, e := range batch {
			ids = append(ids, e.ID)
		}
		return ids
	}

	t.Run("a created entry is pending with the fields it was given", func(t *testing.T) {
		repo := newStore(t)
		before := time.Now().Add(-time.Second)
		created := entry()
		created.CreatedAt = time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)

		require.NoError(t, repo.Create(ctx, created))

		assert.NotEqual(t, uuid.Nil, created.ID, "Create gives an entry without an id one")
		assert.Equal(t, "pending", created.Status)
		assert.True(t, created.CreatedAt.After(before), "Create stamps CreatedAt, replacing the caller's: got %s", created.CreatedAt)
		batch, err := repo.GetPendingBatch(ctx, 10)
		require.NoError(t, err)
		require.Len(t, batch, 1)
		got := batch[0]
		assert.Equal(t, created.ID, got.ID)
		assert.Nil(t, got.MessageProcessingID)
		assert.Equal(t, "task", got.AggregateType)
		assert.Equal(t, created.AggregateID, got.AggregateID)
		assert.Equal(t, "contract.event", got.EventType)
		assert.JSONEq(t, `{"contract":true,"n":1}`, string(got.Payload))
		assert.Equal(t, streams.TaskStatusUpdatedV1, got.StreamName)
		assert.Equal(t, "pending", got.Status)
		assert.Zero(t, got.RetryCount)
		assert.True(t, created.CreatedAt.Equal(got.CreatedAt), "CreatedAt reads back as stamped: got %s, want %s", got.CreatedAt, created.CreatedAt)
		assert.Nil(t, got.ProcessedAt)
		assert.Nil(t, got.ErrorMessage)
		assert.Nil(t, got.NextAttemptAt)
	})

	t.Run("a created entry keeps the id it was given", func(t *testing.T) {
		repo := newStore(t)
		id := uuid.New()
		created := entry()
		created.ID = id

		require.NoError(t, repo.Create(ctx, created))

		assert.Equal(t, []uuid.UUID{id}, pendingIDs(t, repo))
	})

	t.Run("an id already stored is refused", func(t *testing.T) {
		repo := newStore(t)
		first := entry()
		require.NoError(t, repo.Create(ctx, first))
		again := entry()
		again.ID = first.ID

		require.Error(t, repo.Create(ctx, again))
	})

	t.Run("what the caller changes after Create is not stored", func(t *testing.T) {
		repo := newStore(t)
		created := entry()
		require.NoError(t, repo.Create(ctx, created))

		created.StreamName = streams.RunCancelledV1
		created.Payload[2] = 'X'

		batch, err := repo.GetPendingBatch(ctx, 10)
		require.NoError(t, err)
		require.Len(t, batch, 1)
		assert.Equal(t, streams.TaskStatusUpdatedV1, batch[0].StreamName)
		assert.JSONEq(t, `{"contract":true,"n":1}`, string(batch[0].Payload))
	})

	t.Run("pending entries come in creation order, at most limit of them", func(t *testing.T) {
		repo := newStore(t)
		first, second, third := entry(), entry(), entry()
		second.AggregateID = first.AggregateID
		for _, e := range []*outbox.Entry{first, second, third} {
			require.NoError(t, repo.Create(ctx, e))
		}
		assert.True(t, second.CreatedAt.After(first.CreatedAt), "a later Create stamps a later CreatedAt")
		assert.True(t, third.CreatedAt.After(second.CreatedAt), "a later Create stamps a later CreatedAt")

		batch, err := repo.GetPendingBatch(ctx, 2)

		require.NoError(t, err)
		require.Len(t, batch, 2)
		assert.Equal(t, first.ID, batch[0].ID)
		assert.Equal(t, second.ID, batch[1].ID)
		assert.Equal(t, []uuid.UUID{first.ID, second.ID, third.ID}, pendingIDs(t, repo))
	})

	t.Run("an outbox with nothing pending answers an empty batch", func(t *testing.T) {
		repo := newStore(t)

		batch, err := repo.GetPendingBatch(ctx, 10)

		require.NoError(t, err)
		assert.Empty(t, batch)
	})

	t.Run("a processed entry is no longer pending", func(t *testing.T) {
		repo := newStore(t)
		kept, processed := entry(), entry()
		require.NoError(t, repo.Create(ctx, kept))
		require.NoError(t, repo.Create(ctx, processed))

		require.NoError(t, repo.MarkProcessed(ctx, processed.ID))

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a batch of processed entries is no longer pending", func(t *testing.T) {
		repo := newStore(t)
		kept, one, two := entry(), entry(), entry()
		for _, e := range []*outbox.Entry{kept, one, two} {
			require.NoError(t, repo.Create(ctx, e))
		}

		require.NoError(t, repo.MarkProcessedBatch(ctx, []uuid.UUID{one.ID, two.ID}))
		require.NoError(t, repo.MarkProcessedBatch(ctx, nil), "an empty batch changes nothing")
		require.NoError(t, repo.MarkProcessedBatch(ctx, []uuid.UUID{uuid.New()}), "an id the outbox does not hold is left out of a batch")

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a failed entry is no longer pending", func(t *testing.T) {
		repo := newStore(t)
		kept, failed := entry(), entry()
		require.NoError(t, repo.Create(ctx, kept))
		require.NoError(t, repo.Create(ctx, failed))

		require.NoError(t, repo.MarkFailed(ctx, failed.ID, "the stream refused it"))

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a retry is counted on the entry, which stays pending", func(t *testing.T) {
		repo := newStore(t)
		retried := entry()
		require.NoError(t, repo.Create(ctx, retried))

		require.NoError(t, repo.IncrementRetry(ctx, retried.ID))
		require.NoError(t, repo.IncrementRetry(ctx, retried.ID))

		batch, err := repo.GetPendingBatch(ctx, 10)
		require.NoError(t, err)
		require.Len(t, batch, 1)
		assert.Equal(t, retried.ID, batch[0].ID)
		assert.Equal(t, 2, batch[0].RetryCount)
		assert.Equal(t, "pending", batch[0].Status)
	})

	t.Run("every entry is read back whatever its status, in creation order", func(t *testing.T) {
		repo := newStore(t)
		processed, failed, retried, batched := entry(), entry(), entry(), entry()
		for _, e := range []*outbox.Entry{processed, failed, retried, batched} {
			require.NoError(t, repo.Create(ctx, e))
		}
		require.NoError(t, repo.MarkProcessed(ctx, processed.ID))
		require.NoError(t, repo.MarkFailed(ctx, failed.ID, "the stream refused it"))
		require.NoError(t, repo.IncrementRetry(ctx, retried.ID))
		require.NoError(t, repo.MarkProcessedBatch(ctx, []uuid.UUID{batched.ID}))

		entries := repo.Entries()

		require.Len(t, entries, 4)
		ids, statuses := make([]uuid.UUID, 0, 4), make([]string, 0, 4)
		for _, e := range entries {
			ids = append(ids, e.ID)
			statuses = append(statuses, e.Status)
		}
		assert.Equal(t, []uuid.UUID{processed.ID, failed.ID, retried.ID, batched.ID}, ids)
		assert.Equal(t, []string{"processed", "failed", "pending", "processed"}, statuses)
		assert.NotNil(t, entries[0].ProcessedAt, "a processed entry records when")
		assert.Nil(t, entries[0].ErrorMessage)
		require.NotNil(t, entries[1].ErrorMessage, "a failed entry keeps its error")
		assert.Equal(t, "the stream refused it", *entries[1].ErrorMessage)
		assert.Nil(t, entries[1].ProcessedAt)
		assert.Equal(t, 1, entries[2].RetryCount)
		assert.Nil(t, entries[2].ProcessedAt)
		assert.NotNil(t, entries[3].ProcessedAt, "an entry processed in a batch records when")
		assert.Equal(t, streams.TaskStatusUpdatedV1, entries[2].StreamName)
		assert.JSONEq(t, `{"contract":true,"n":1}`, string(entries[2].Payload))
	})

	t.Run("an id the outbox does not hold is an error", func(t *testing.T) {
		repo := newStore(t)
		unknown := uuid.New()

		assert.Error(t, repo.MarkProcessed(ctx, unknown))
		assert.Error(t, repo.MarkFailed(ctx, unknown, "no such entry"))
		assert.Error(t, repo.IncrementRetry(ctx, unknown))
	})
}
