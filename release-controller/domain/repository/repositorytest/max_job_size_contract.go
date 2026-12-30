package repositorytest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
)

// RunMaxJobSizeContract holds the repository newRepo builds to the behaviour
// of repository.MaxJobSizeRepository. Each test gets a repository of its own
// from newRepo, over a store that holds no maximum Job size.
func RunMaxJobSizeContract(t *testing.T, newRepo func(t *testing.T) repository.MaxJobSizeRepository) {
	t.Helper()
	ctx := context.Background()
	told := time.Date(2026, 12, 30, 9, 0, 0, 123456000, time.UTC)
	small := pkg_model.MaxJobSizes{Default: pkg_model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000}}
	raised := pkg_model.MaxJobSizes{Default: small.Default, Projects: map[string]pkg_model.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}

	kept := func(t *testing.T, repo repository.MaxJobSizeRepository, tenant string) pkg_model.MaxJobSizes {
		t.Helper()
		most, known, err := repo.Get(ctx, tenant)
		require.NoError(t, err)
		require.True(t, known)
		return most
	}

	t.Run("a tenant whose worker told none has none", func(t *testing.T) {
		most, known, err := newRepo(t).Get(ctx, "acme")
		require.NoError(t, err)
		assert.False(t, known)
		assert.Equal(t, pkg_model.MaxJobSizes{}, most)
	})

	t.Run("each tenant keeps its own", func(t *testing.T) {
		repo := newRepo(t)
		require.NoError(t, repo.Save(ctx, "acme", told, small))
		require.NoError(t, repo.Save(ctx, "globex", told, raised))

		assert.Equal(t, small, kept(t, repo, "acme"))
		assert.Equal(t, raised, kept(t, repo, "globex"))
	})

	t.Run("a later one replaces it", func(t *testing.T) {
		repo := newRepo(t)
		require.NoError(t, repo.Save(ctx, "acme", told, small))
		require.NoError(t, repo.Save(ctx, "acme", told.Add(time.Microsecond), raised))

		assert.Equal(t, raised, kept(t, repo, "acme"))
	})

	t.Run("one told earlier, saved after it, changes nothing", func(t *testing.T) {
		repo := newRepo(t)
		require.NoError(t, repo.Save(ctx, "acme", told, raised))
		require.NoError(t, repo.Save(ctx, "acme", told.Add(-time.Microsecond), small))
		require.NoError(t, repo.Save(ctx, "acme", told, raised))

		assert.Equal(t, raised, kept(t, repo, "acme"))
	})
}
