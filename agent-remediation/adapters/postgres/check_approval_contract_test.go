//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
)

// awaitingRow records the try 1 fix row of r's release waiting for check
// approval, with node model.a awaiting and model.b settled, and returns it.
func awaitingRow(t *testing.T, env contractEnv, r remediation.Remediation) fix.View {
	t.Helper()
	require.NoError(t, env.fixes.Upsert(context.Background(), fix.Fix{
		Source: "compile", ReleaseID: r.ReleaseID, Round: r.Round, RemediationID: r.ID.String(), NodeID: "model.a",
		ResolvedNodeIDs: []string{"model.a", "model.b"}, Try: 1, Status: fix.StatusAwaitingApproval,
		NodeOutcomes: map[string]fix.NodeOutcome{
			"model.a": {Status: fix.StatusAwaitingApproval},
			"model.b": {Status: fix.StatusSkipped, Reason: "no remediation type matches this failure"},
		},
		Edits:     []fix.FileEdit{{Path: "models/a.sql", ContentURI: "s3://b/a.sql", DiffURI: "s3://b/a.diff", TargetNodeID: "model.a", MemberNodeIDs: []string{"model.a"}}},
		Rationale: "fixed the select", Repo: "org/repo", CommitSHA: "abc", SourceResolved: true, CreatedAt: contractBase,
	}))
	return findTry(t, env, r.ReleaseID, 1)
}

// The answer to a check approval is recorded once, on a row that waits, and
// read back on the row; no later write of the row's try changes it.
func TestFixRepository_AnswerCheckApprovalRecordsOneAnswerThatStays(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		r := mustCreate(t, env, newRemediation("rel-answer", 1, contractBase))
		row := awaitingRow(t, env, r)
		require.Nil(t, row.CheckApproval)
		at := contractBase.Add(time.Minute)

		hit, err := env.fixes.AnswerCheckApproval(ctx, row.ID, fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: at})
		require.NoError(t, err)
		require.True(t, hit)
		hit, err = env.fixes.AnswerCheckApproval(ctx, row.ID, fix.CheckApproval{Answer: fix.CheckAnswerReject, AnsweredBy: "bob", AnsweredAt: at})
		require.NoError(t, err)
		require.False(t, hit, "the first answer stands")

		want := &fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: at}
		got := findTry(t, env, "rel-answer", 1)
		require.Equal(t, want, utcApproval(got.CheckApproval))

		require.NoError(t, env.fixes.Upsert(ctx, fix.Fix{
			Source: "compile", ReleaseID: "rel-answer", Round: 1, RemediationID: r.ID.String(), NodeID: "model.a",
			Try: 1, Status: fix.StatusVerifying, CreatedAt: contractBase,
		}))
		got = findTry(t, env, "rel-answer", 1)
		require.Equal(t, fix.StatusVerifying, got.Status)
		require.Equal(t, want, utcApproval(got.CheckApproval), "the try's next row keeps the answer")
	})
}

// Only a row that waits for check approval takes an answer, and an unknown id
// is not found.
func TestFixRepository_AnswerCheckApprovalNeedsARowThatWaits(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		require.NoError(t, env.fixes.Upsert(ctx, fix.Fix{
			Source: "compile", ReleaseID: "rel-no-wait", Round: 1, NodeID: "model.a", Try: 1,
			Status: fix.StatusVerifying, CreatedAt: contractBase,
		}))
		row := findTry(t, env, "rel-no-wait", 1)
		a := fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: contractBase}

		hit, err := env.fixes.AnswerCheckApproval(ctx, row.ID, a)
		require.NoError(t, err)
		require.False(t, hit)
		require.Nil(t, findTry(t, env, "rel-no-wait", 1).CheckApproval)

		_, err = env.fixes.AnswerCheckApproval(ctx, "00000000-0000-0000-0000-000000000000", a)
		require.ErrorIs(t, err, repository.ErrNotFound)
		// An id that is not a UUID names no fix either, rather than failing
		// the uuid cast in Postgres.
		_, err = env.fixes.AnswerCheckApproval(ctx, "not-a-uuid", a)
		require.ErrorIs(t, err, repository.ErrNotFound)
	})
}

// A try that waits for check approval is still in flight: it spends none of
// the round's tries.
func TestFixRepository_CountTriesLeavesOutARowThatWaits(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		r := mustCreate(t, env, newRemediation("rel-count-wait", 1, contractBase))
		awaitingRow(t, env, r)

		n, err := env.fixes.CountTries(ctx, "rel-count-wait", 1)
		require.NoError(t, err)
		require.Zero(t, n)
	})
}

// A system failure fails a row that waits, keeping its drafts and its answer,
// and a redrive reopens it waiting with the outcomes given.
func TestFixRepository_FailAndReopenARowThatWaits(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		r := mustCreate(t, env, newRemediation("rel-fail-wait", 1, contractBase))
		row := awaitingRow(t, env, r)
		_, err := env.fixes.AnswerCheckApproval(ctx, row.ID, fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: contractBase})
		require.NoError(t, err)

		hit, err := env.fixes.FailAwaitingApproval(ctx, row.ID, "stuck; dead-lettered")
		require.NoError(t, err)
		require.True(t, hit)
		failed := findTry(t, env, "rel-fail-wait", 1)
		require.Equal(t, fix.StatusFailed, failed.Status)
		require.Equal(t, "stuck; dead-lettered", failed.VerifyError)
		require.Equal(t, fix.NodeOutcome{Status: fix.StatusFailed}, failed.NodeOutcomes["model.a"])
		require.Equal(t, row.NodeOutcomes["model.b"], failed.NodeOutcomes["model.b"], "a settled node keeps its outcome")
		require.Equal(t, row.Edits, failed.Edits)
		require.Equal(t, row.Rationale, failed.Rationale)
		require.NotNil(t, failed.CheckApproval)
		hit, err = env.fixes.FailAwaitingApproval(ctx, row.ID, "again")
		require.NoError(t, err)
		require.False(t, hit, "a row that no longer waits is left as it is")

		hit, err = env.fixes.ReopenFixRow(ctx, r.ID, 1, fix.StatusAwaitingApproval, row.NodeOutcomes)
		require.NoError(t, err)
		require.True(t, hit)
		reopened := findTry(t, env, "rel-fail-wait", 1)
		require.Equal(t, fix.StatusAwaitingApproval, reopened.Status)
		require.Empty(t, reopened.VerifyError)
		require.Equal(t, row.NodeOutcomes, reopened.NodeOutcomes)
		require.Equal(t, fix.CheckAnswerRun, reopened.CheckApproval.Answer)
	})
}

// ClaimNext leaves a remediation whose try waits for check approval alone
// until the try's fix row holds an answer.
func TestRemediationRepository_ClaimNextSkipsATryThatWaitsUntilItIsAnswered(t *testing.T) {
	forEachImpl(t, func(t *testing.T, env contractEnv) {
		ctx := context.Background()
		waiting := mustCreate(t, env, newRemediation("rel-claim-wait", 1, contractBase))
		startTry(t, env, waiting, remediation.TryAwaitingApproval, contractBase.Add(time.Hour))
		row := awaitingRow(t, env, waiting)

		_, found, err := env.remediations.ClaimNext(ctx, "w", contractBase, time.Minute)
		require.NoError(t, err)
		require.False(t, found, "nothing to do before a person answers")

		_, err = env.fixes.AnswerCheckApproval(ctx, row.ID, fix.CheckApproval{Answer: fix.CheckAnswerReject, AnsweredAt: contractBase})
		require.NoError(t, err)
		id, found, err := env.remediations.ClaimNext(ctx, "w", contractBase, time.Minute)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, waiting.ID, id)
	})
}

// utcApproval is a in UTC, for comparing a time read back from Postgres.
func utcApproval(a *fix.CheckApproval) *fix.CheckApproval {
	if a == nil {
		return nil
	}
	c := *a
	c.AnsweredAt = c.AnsweredAt.UTC()
	return &c
}

// An id in any form uuid.Parse reads names its fix for the answer and for the
// read that follows it, so an answer recorded through a urn:uuid: id is read
// back through the same id rather than failing the uuid cast in Postgres; an
// id that is not a UUID names no fix.
func TestFixRepository_GetAndAnswerReadTheSameIDForms(t *testing.T) {
	db := newTestDB(t)
	ctx := context.Background()
	repo := NewFixRepository(db, nil)
	require.NoError(t, repo.Upsert(ctx, fix.Fix{
		Source: "compile", ReleaseID: "rel-id-forms", Round: 1, NodeID: "model.a", Try: 1,
		Status: fix.StatusAwaitingApproval, CreatedAt: contractBase,
	}))
	rows, err := repo.List(ctx, repository.FixFilter{ReleaseID: "rel-id-forms"})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	urn := "urn:uuid:" + rows[0].ID

	hit, err := repo.AnswerCheckApproval(ctx, urn, fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: contractBase})
	require.NoError(t, err)
	require.True(t, hit)
	got, err := repo.Get(ctx, urn)
	require.NoError(t, err)
	require.Equal(t, rows[0].ID, got.ID)
	require.NotNil(t, got.CheckApproval)

	_, err = repo.Get(ctx, "not-a-uuid")
	require.ErrorIs(t, err, repository.ErrNotFound)
}
