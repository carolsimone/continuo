//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/flow"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// withFailureText runs fn with the failure-text repository of a begun unit of
// work, and commits it when fn returns no error.
func withFailureText(t *testing.T, env contractEnv, fn func(repo repository.FailureTextRepository) error) error {
	t.Helper()
	u := env.newUoW()
	require.NoError(t, u.Begin(context.Background()))
	defer func() { _ = u.Rollback() }()
	if err := fn(u.FailureTextRepo()); err != nil {
		return err
	}
	return u.Commit()
}

// seedFailedFix records a fix of the release whose release check failed: one
// node handed over with a message, one failed by the check with none, and the
// check's error. It returns the fix's id.
func seedFailedFix(t *testing.T, env contractEnv, release string) string {
	t.Helper()
	ctx := context.Background()
	checks := []fix.ReleaseCheck{
		{Project: "svc", Kind: "dbt", CheckID: "chk-1-" + release, Phase: fix.PhaseQueued},
		{Project: "svc2", Kind: "dbt", CheckID: "chk-2-" + release, Phase: fix.PhaseQueued},
	}
	require.NoError(t, env.fixes.Upsert(ctx, fix.Fix{
		Source: "validation", ReleaseID: release, Round: 1, Try: 1, NodeID: "model.a",
		ResolvedNodeIDs: []string{"model.a", "model.b"}, Status: fix.StatusVerifying, ReleaseChecks: checks,
		Edits:     []fix.FileEdit{{Path: "models/a.sql", ContentURI: "s3://c", DiffURI: "s3://d", TargetNodeID: "model.a"}},
		CreatedAt: contractBase,
		NodeOutcomes: map[string]fix.NodeOutcome{
			"model.a": {Status: fix.StatusVerifying},
			"model.b": {Status: fix.StatusSkipped, Reason: "row ann@acme.com", Code: model.HandoverReasonDeclined},
		},
	}))
	id := findTry(t, env, release, 1).ID
	checks[0].Phase, checks[0].Error = fix.PhaseFailed, "model.a: ann@acme.com is not unique"
	checks[1].Phase = fix.PhasePassed
	hit, err := env.fixes.MarkVerifyFailed(ctx, id, "release check failed: ann@acme.com", checks)
	require.NoError(t, err)
	require.True(t, hit)
	return id
}

// TestFailureTextRepository_ListsAndSavesTheFailureTextOfFixRows: a list reads
// each row's outcomes, verify error and release check errors, by release and
// page; a save writes only those strings back, so the row keeps its status,
// codes, edits and checks.
func TestFailureTextRepository_ListsAndSavesTheFailureTextOfFixRows(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		a := seedFailedFix(t, env, "rel-erase-a")
		require.NoError(t, env.fixes.Upsert(ctx, fix.Fix{
			Source: "validation", ReleaseID: "rel-erase-b", Round: 1, Try: 1, NodeID: "model.c",
			Status: fix.StatusProposed, CreatedAt: contractBase,
		}))
		b := findTry(t, env, "rel-erase-b", 1).ID
		first, second := a, b
		if b < a {
			first, second = b, a
		}

		wantA := fix.FailureText{
			FixID: a, ReleaseID: "rel-erase-a",
			Outcomes: map[string]fix.NodeOutcome{
				"model.a": {Status: fix.StatusFailed},
				"model.b": {Status: fix.StatusSkipped, Reason: "row ann@acme.com", Code: model.HandoverReasonDeclined},
			},
			VerifyError: "release check failed: ann@acme.com",
			CheckErrors: []string{"model.a: ann@acme.com is not unique", ""},
		}
		wantB := fix.FailureText{FixID: b, ReleaseID: "rel-erase-b"}
		require.NoError(t, withFailureText(t, env, func(repo repository.FailureTextRepository) error {
			all, err := repo.ListFailureText(ctx, repository.FailureTextFilter{})
			require.NoError(t, err)
			require.Len(t, all, 2)
			assert.Equal(t, first, all[0].FixID, "ordered by id")
			byID := map[string]fix.FailureText{all[0].FixID: all[0], all[1].FixID: all[1]}
			assert.Equal(t, wantA, byID[a])
			assert.Equal(t, wantB, byID[b])

			ofA, err := repo.ListFailureText(ctx, repository.FailureTextFilter{ReleaseID: "rel-erase-a"})
			require.NoError(t, err)
			assert.Equal(t, []fix.FailureText{wantA}, ofA)

			page, err := repo.ListFailureText(ctx, repository.FailureTextFilter{Limit: 1})
			require.NoError(t, err)
			require.Len(t, page, 1)
			assert.Equal(t, first, page[0].FixID)
			page, err = repo.ListFailureText(ctx, repository.FailureTextFilter{After: first, Limit: 1})
			require.NoError(t, err)
			require.Len(t, page, 1)
			assert.Equal(t, second, page[0].FixID)
			return nil
		}))

		erased, _ := wantA.EraseNodes([]string{"model.b"})
		require.NoError(t, withFailureText(t, env, func(repo repository.FailureTextRepository) error {
			return repo.SaveFailureText(ctx, erased)
		}))
		got, err := env.fixes.Get(ctx, a)
		require.NoError(t, err)
		assert.Equal(t, map[string]fix.NodeOutcome{
			"model.a": {Status: fix.StatusFailed},
			"model.b": {Status: fix.StatusSkipped, Code: model.HandoverReasonDeclined},
		}, got.NodeOutcomes)
		assert.Empty(t, got.VerifyError)
		require.Len(t, got.ReleaseChecks, 2)
		assert.Equal(t, fix.ReleaseCheck{Project: "svc", Kind: "dbt", CheckID: "chk-1-rel-erase-a", Phase: fix.PhaseFailed}, got.ReleaseChecks[0])
		assert.Equal(t, fix.StatusFailed, got.Status)
		assert.Equal(t, "models/a.sql", got.Edits[0].Path)
		assert.Equal(t, []string{"model.a", "model.b"}, got.ResolvedNodeIDs)

		require.NoError(t, withFailureText(t, env, func(repo repository.FailureTextRepository) error {
			again, err := repo.ListFailureText(ctx, repository.FailureTextFilter{ReleaseID: "rel-erase-a"})
			require.NoError(t, err)
			assert.Equal(t, []fix.FailureText{erased}, again, "a list reads back what was saved")
			return nil
		}))
	})
}

// TestFailureTextRepository_SaveRefusesTextThatIsNotTheRows: an unknown row is
// ErrNotFound, and trigger lines or check errors the row does not have are
// refused with nothing written.
func TestFailureTextRepository_SaveRefusesTextThatIsNotTheRows(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		id := seedFailedFix(t, env, "rel-erase-refuse")
		save := func(text fix.FailureText) error {
			return withFailureText(t, env, func(repo repository.FailureTextRepository) error {
				return repo.SaveFailureText(ctx, text)
			})
		}

		require.ErrorIs(t, save(fix.FailureText{FixID: uuid.NewString()}), repository.ErrNotFound)
		require.Error(t, save(fix.FailureText{FixID: id, TriggerLines: []fix.TriggerLine{{NodeID: "model.a"}}, CheckErrors: []string{"", ""}}),
			"the row stores no heal trigger")
		require.Error(t, save(fix.FailureText{FixID: id, CheckErrors: []string{""}}), "the row has two release checks")

		got, err := env.fixes.Get(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, "release check failed: ann@acme.com", got.VerifyError, "a refused save writes nothing")
	})
}

// TestRemediationRepository_FindsCountsAndDeletesATenantsFinishedRounds: the
// running round of a tenant (of a release) is found; the done and
// system_failure rounds are counted and deleted at most limit at a time,
// oldest first, with their tries, clusters and steps, leaving their fixes
// with no remediation; a running round and another tenant's rounds stay.
func TestRemediationRepository_FindsCountsAndDeletesATenantsFinishedRounds(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		round := func(tenantID, release string, n int, status remediation.RemediationStatus) remediation.Remediation {
			r := newRemediation(release, n, contractBase.Add(time.Duration(n)*time.Minute))
			r.TenantID = tenantID
			r = mustCreate(t, env, r)
			startTry(t, env, r, remediation.TryPassed, contractBase.Add(time.Duration(10)*time.Minute))
			require.NoError(t, env.remediations.SaveCluster(ctx, remediation.Cluster{
				RemediationID: r.ID, Try: 1, Cluster: 1, Kind: flow.ClusterSingle, TargetNodeID: "n",
				Members: []string{"n"}, Status: remediation.ClusterChecked, Draft: 1,
			}))
			r.CurrentTry = 1
			r.Status = status
			require.NoError(t, env.remediations.SaveRemediation(ctx, r))
			return r
		}
		done := round("default", "rel-del-1", 1, remediation.StatusDone)
		failed := round("default", "rel-del-1", 2, remediation.StatusSystemFailure)
		running := round("default", "rel-del-2", 3, remediation.StatusRunning)
		theirs := round("globex", "rel-del-1", 1, remediation.StatusDone)
		fixOfDone := insertRunnerFix(t, env, "rel-del-1", 1, done.ID)

		got, found, err := env.remediations.FindRunning(ctx, "default", "")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, running.ID, got.ID)
		assert.Equal(t, 3, got.Round)
		_, found, err = env.remediations.FindRunning(ctx, "default", "rel-del-1")
		require.NoError(t, err)
		assert.False(t, found, "no round of rel-del-1 runs")
		_, found, err = env.remediations.FindRunning(ctx, "globex", "")
		require.NoError(t, err)
		assert.False(t, found)

		for _, c := range []struct {
			tenant, release string
			want            int64
		}{{"default", "", 2}, {"default", "rel-del-1", 2}, {"default", "rel-del-2", 0}, {"globex", "", 1}} {
			n, err := env.remediations.CountFinished(ctx, c.tenant, c.release)
			require.NoError(t, err)
			assert.Equal(t, c.want, n, "%s %s", c.tenant, c.release)
		}

		n, err := env.remediations.DeleteFinished(ctx, "default", "rel-del-1", 1)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n, "at most limit")
		_, err = env.remediations.Get(ctx, done.ID)
		require.ErrorIs(t, err, repository.ErrRemediationNotFound, "the oldest first")
		assert.Zero(t, env.childRows(t, done.ID), "tries, clusters and steps go with it")
		assert.Empty(t, env.fixRemediation(t, fixOfDone), "its fix stays, with no remediation")

		n, err = env.remediations.DeleteFinished(ctx, "default", "", 10)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n)
		_, err = env.remediations.Get(ctx, failed.ID)
		require.ErrorIs(t, err, repository.ErrRemediationNotFound)

		n, err = env.remediations.DeleteFinished(ctx, "default", "", 10)
		require.NoError(t, err)
		assert.Zero(t, n, "a running round is never deleted")
		for _, kept := range []uuid.UUID{running.ID, theirs.ID} {
			_, err := env.remediations.Get(ctx, kept)
			require.NoError(t, err)
		}
		assert.Contains(t, env.fixIDs(t), fixOfDone)
	})
}
