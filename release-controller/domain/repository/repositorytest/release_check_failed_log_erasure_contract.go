// Package repositorytest holds contract suites for the repository ports of the
// release-controller domain, so an in-memory fake and the adapter behind a port
// are held to the same behaviour by the same assertions.
package repositorytest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
)

var created = time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)

func candidate(id string) *releasecheck.Check {
	return releasecheck.NewCandidate(id, "core", release.Image{Tag: "img:1"}, false, false, "org/core", "abc", release.ManifestKindDbt, created)
}

func fix(id, verifies string) *releasecheck.Check {
	return releasecheck.NewFix(id, "core", release.Image{Tag: "img:1"}, verifies, 1, 1, "", release.ManifestKindDbt, created)
}

// RunReleaseCheckFailedLogErasureContract holds the repository newRepo builds to the
// behaviour of the methods a failed-log erasure uses. Each test gets a
// repository of its own from newRepo, over a store that holds no check.
func RunReleaseCheckFailedLogErasureContract(t *testing.T, newRepo func(t *testing.T) repository.ReleaseCheckRepository) {
	t.Helper()
	ctx := context.Background()

	t.Run("CheckIDsAfter pages through the checks of both kinds in id order", func(t *testing.T) {
		repo := newRepo(t)
		for _, c := range []*releasecheck.Check{candidate("rel-b"), fix("rel-a-fix", "rel-b"), candidate("rel-c"), candidate("rel-a")} {
			require.NoError(t, repo.Save(ctx, c))
		}

		first, err := repo.CheckIDsAfter(ctx, "", 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"rel-a", "rel-a-fix"}, first)

		second, err := repo.CheckIDsAfter(ctx, first[len(first)-1], 2)
		require.NoError(t, err)
		assert.Equal(t, []string{"rel-b", "rel-c"}, second)

		last, err := repo.CheckIDsAfter(ctx, "rel-c", 2)
		require.NoError(t, err)
		assert.Empty(t, last)
	})

	t.Run("FixIDsVerifying lists the fixes of one release in id order", func(t *testing.T) {
		repo := newRepo(t)
		for _, c := range []*releasecheck.Check{candidate("rel-7"), fix("verify-rel-7-t2", "rel-7"), fix("verify-rel-7-t1", "rel-7"), fix("verify-rel-8-t1", "rel-8")} {
			require.NoError(t, repo.Save(ctx, c))
		}

		ids, err := repo.FixIDsVerifying(ctx, "rel-7")
		require.NoError(t, err)
		assert.Equal(t, []string{"verify-rel-7-t1", "verify-rel-7-t2"}, ids)

		none, err := repo.FixIDsVerifying(ctx, "rel-none")
		require.NoError(t, err)
		assert.Empty(t, none)
	})

	t.Run("SaveErasedFailureText writes the failure text and nothing else", func(t *testing.T) {
		repo := newRepo(t)
		stored := candidate("rel-e")
		require.NoError(t, stored.TransitionToParsing(created))
		require.NoError(t, stored.TransitionToValidating(release.TopologyRef{}, []string{"model.core.a"}, created))
		stored.RecordValidationResults([]releasecheck.NodeValidationResult{
			{NodeID: "model.core.a", Status: "failed", DBTLogURI: "s3://b/a.log", DurationMS: 10, Detail: "boom"},
		})
		require.NoError(t, stored.Fail("validation_failed", "model.core.a failed: boom", []string{"model.core.a"}, created.Add(time.Minute)))
		stored.SetRejectionPayload([]byte(`{"release_id":"rel-e","error_detail":"boom"}`))
		require.NoError(t, repo.Save(ctx, stored))

		// A copy of the check that never left received carries only erased text:
		// the write takes its text and keeps every other stored fact.
		erased := candidate("rel-e")
		erased.RecordValidationResults([]releasecheck.NodeValidationResult{
			{NodeID: "model.core.a", Status: "failed", DurationMS: 10},
		})
		erased.SetRejectionPayload([]byte(`{"release_id":"rel-e","error_detail":""}`))
		require.NoError(t, repo.SaveErasedFailureText(ctx, erased))

		got, err := repo.Get(ctx, "rel-e")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, []releasecheck.NodeValidationResult{{Stage: "validation", NodeID: "model.core.a", Status: "failed", DurationMS: 10}}, got.PerNodeResults())
		assert.Empty(t, got.FailDetail())
		assert.JSONEq(t, `{"release_id":"rel-e","error_detail":""}`, string(got.RejectionPayload()))
		assert.Equal(t, releasecheck.StatusRejected, got.Status())
		assert.Equal(t, "validation_failed", got.FailReason())
		assert.Equal(t, []string{"model.core.a"}, got.FailingNodes())
		assert.Equal(t, []string{"model.core.a"}, got.ValidationNodeIDs())
		assert.Len(t, got.Transitions(), 4)
	})

	t.Run("SaveErasedFailureText refuses a check no row holds", func(t *testing.T) {
		repo := newRepo(t)
		assert.Error(t, repo.SaveErasedFailureText(ctx, candidate("rel-unknown")))
	})
}
