package repositorytest

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	repository "github.com/carolsimone/continuo/run-controller/domain/repository"
)

// LiveScheduleModelStore is a repository.LiveScheduleModels the suite can fill.
// A store holds nothing of the tenants the suite makes up, and whatever the
// suite plants is gone when its test ends.
type LiveScheduleModelStore interface {
	repository.LiveScheduleModels
	// PlantLiveRelease makes the tenant's live release a release with one model
	// per name in scheduleNames, carrying that schedule name; an empty name is
	// a model of no schedule. The suite plants each tenant's release once.
	PlantLiveRelease(t *testing.T, tenantID string, scheduleNames ...string)
}

// RunLiveScheduleModelsContract holds the implementation newStore builds to the
// behaviour every repository.LiveScheduleModels shares. Each test gets a store
// of its own from newStore.
func RunLiveScheduleModelsContract(t *testing.T, newStore func(t *testing.T) LiveScheduleModelStore) {
	t.Helper()
	ctx := context.Background()
	tenant := func() string { return "contract-" + uuid.NewString() }
	countOf := func(t *testing.T, store LiveScheduleModelStore, tenantID, name string) int {
		t.Helper()
		n, err := store.CountOf(ctx, tenantID, name)
		require.NoError(t, err)
		return n
	}

	t.Run("the live release's models are counted per schedule name, leaving out the models of no schedule", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		store.PlantLiveRelease(t, tenantID, "daily", "seeds", "daily", "", "daily", "")

		counts, err := store.CountByScheduleName(ctx, tenantID)

		require.NoError(t, err)
		assert.Equal(t, map[string]int{"daily": 3, "seeds": 1}, counts)
		assert.Equal(t, 3, countOf(t, store, tenantID, "daily"))
		assert.Equal(t, 1, countOf(t, store, tenantID, "seeds"))
		assert.Zero(t, countOf(t, store, tenantID, "weekly"), "a name no model carries has none")
		assert.Zero(t, countOf(t, store, tenantID, ""), "the empty name is no schedule's, so it counts none")
	})

	t.Run("a tenant with no live release has no models", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()

		counts, err := store.CountByScheduleName(ctx, tenantID)

		require.NoError(t, err)
		assert.Empty(t, counts)
		assert.Zero(t, countOf(t, store, tenantID, "daily"))
	})

	t.Run("each tenant's counts are of its own live release", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		store.PlantLiveRelease(t, mine, "daily", "daily")
		store.PlantLiveRelease(t, theirs, "daily", "weekly")

		mineCounts, err := store.CountByScheduleName(ctx, mine)
		require.NoError(t, err)
		theirCounts, err := store.CountByScheduleName(ctx, theirs)
		require.NoError(t, err)

		assert.Equal(t, map[string]int{"daily": 2}, mineCounts)
		assert.Equal(t, map[string]int{"daily": 1, "weekly": 1}, theirCounts)
		assert.Zero(t, countOf(t, store, mine, "weekly"), "another tenant's weekly is not this tenant's")
		assert.Equal(t, 1, countOf(t, store, theirs, "daily"))
	})
}
