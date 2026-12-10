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
)

// RunRepositoryContract holds the repository newRepo builds to the behaviour
// every outbox.Repository shares, through the methods of the port only. Each
// test gets a repository of its own from newRepo, over an outbox that holds no
// row, with a transaction open for GetPendingBatch's row locks; whatever the
// test writes is gone when it ends.
func RunRepositoryContract(t *testing.T, newRepo func(t *testing.T) outbox.Repository) {
	t.Helper()
	ctx := context.Background()
	entry := func(stream string) *outbox.Entry {
		return &outbox.Entry{
			AggregateType: "task",
			AggregateID:   uuid.New(),
			EventType:     "contract.event",
			Payload:       []byte(`{"stream":"` + stream + `","n":1}`),
			StreamName:    stream,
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
		repo := newRepo(t)
		before := time.Now().Add(-time.Second)
		created := entry("contract:v1")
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
		assert.JSONEq(t, `{"stream":"contract:v1","n":1}`, string(got.Payload))
		assert.Equal(t, "contract:v1", got.StreamName)
		assert.Equal(t, "pending", got.Status)
		assert.Zero(t, got.RetryCount)
		assert.True(t, created.CreatedAt.Equal(got.CreatedAt), "CreatedAt reads back as stamped: got %s, want %s", got.CreatedAt, created.CreatedAt)
		assert.Nil(t, got.ProcessedAt)
		assert.Nil(t, got.ErrorMessage)
		assert.Nil(t, got.NextAttemptAt)
	})

	t.Run("a created entry keeps the id it was given", func(t *testing.T) {
		repo := newRepo(t)
		id := uuid.New()
		created := entry("contract:v1")
		created.ID = id

		require.NoError(t, repo.Create(ctx, created))

		assert.Equal(t, []uuid.UUID{id}, pendingIDs(t, repo))
	})

	t.Run("an id already stored is refused", func(t *testing.T) {
		repo := newRepo(t)
		first := entry("contract:v1")
		require.NoError(t, repo.Create(ctx, first))
		again := entry("contract:v1")
		again.ID = first.ID

		require.Error(t, repo.Create(ctx, again))
	})

	t.Run("what the caller changes after Create is not stored", func(t *testing.T) {
		repo := newRepo(t)
		created := entry("contract:v1")
		require.NoError(t, repo.Create(ctx, created))

		created.StreamName = "changed:v1"
		created.Payload[2] = 'X'

		batch, err := repo.GetPendingBatch(ctx, 10)
		require.NoError(t, err)
		require.Len(t, batch, 1)
		assert.Equal(t, "contract:v1", batch[0].StreamName)
		assert.JSONEq(t, `{"stream":"contract:v1","n":1}`, string(batch[0].Payload))
	})

	t.Run("pending entries come in creation order, at most limit of them", func(t *testing.T) {
		repo := newRepo(t)
		first, second, third := entry("one:v1"), entry("two:v1"), entry("three:v1")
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
		repo := newRepo(t)

		batch, err := repo.GetPendingBatch(ctx, 10)

		require.NoError(t, err)
		assert.Empty(t, batch)
	})

	t.Run("a processed entry is no longer pending", func(t *testing.T) {
		repo := newRepo(t)
		kept, processed := entry("kept:v1"), entry("processed:v1")
		require.NoError(t, repo.Create(ctx, kept))
		require.NoError(t, repo.Create(ctx, processed))

		require.NoError(t, repo.MarkProcessed(ctx, processed.ID))

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a batch of processed entries is no longer pending", func(t *testing.T) {
		repo := newRepo(t)
		kept, one, two := entry("kept:v1"), entry("one:v1"), entry("two:v1")
		for _, e := range []*outbox.Entry{kept, one, two} {
			require.NoError(t, repo.Create(ctx, e))
		}

		require.NoError(t, repo.MarkProcessedBatch(ctx, []uuid.UUID{one.ID, two.ID}))
		require.NoError(t, repo.MarkProcessedBatch(ctx, nil), "an empty batch changes nothing")
		require.NoError(t, repo.MarkProcessedBatch(ctx, []uuid.UUID{uuid.New()}), "an id the outbox does not hold is left out of a batch")

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a failed entry is no longer pending", func(t *testing.T) {
		repo := newRepo(t)
		kept, failed := entry("kept:v1"), entry("failed:v1")
		require.NoError(t, repo.Create(ctx, kept))
		require.NoError(t, repo.Create(ctx, failed))

		require.NoError(t, repo.MarkFailed(ctx, failed.ID, "the stream refused it"))

		assert.Equal(t, []uuid.UUID{kept.ID}, pendingIDs(t, repo))
	})

	t.Run("a retry is counted on the entry, which stays pending", func(t *testing.T) {
		repo := newRepo(t)
		retried := entry("retried:v1")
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

	t.Run("an id the outbox does not hold is an error", func(t *testing.T) {
		repo := newRepo(t)
		unknown := uuid.New()

		assert.Error(t, repo.MarkProcessed(ctx, unknown))
		assert.Error(t, repo.MarkFailed(ctx, unknown, "no such entry"))
		assert.Error(t, repo.IncrementRetry(ctx, unknown))
	})
}
