package fixes_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/adapters/memory"
	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/agent-remediation/service/fixes"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
)

var ctx = context.Background()

// approvalService is a fixes service over a memory store holding one fix row
// of release rel-1, round 1, try 1, in status, and the row's id.
func approvalService(t *testing.T, status fix.Status) (*fixes.Service, string) {
	t.Helper()
	store := memory.NewStore()
	repo := store.FixRepository()
	require.NoError(t, repo.Upsert(ctx, fix.Fix{Source: "compile", ReleaseID: "rel-1", Round: 1, Try: 1, Status: status}))
	views, err := repo.List(ctx, repository.FixFilter{ReleaseID: "rel-1"})
	require.NoError(t, err)
	require.Len(t, views, 1)
	svc := fixes.New(fixes.Deps{
		Repo:   repo,
		NewUoW: func() uow.UnitOfWork { return memory.NewUnitOfWork(store) },
		Clock:  fixedClock{},
	})
	return svc, views[0].ID
}

func TestAnswerCheckApproval_RecordsTheAnswerOfATryThatWaits(t *testing.T) {
	svc, id := approvalService(t, fix.StatusAwaitingApproval)

	v, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerRun, "alice")

	require.NoError(t, err)
	require.NotNil(t, v.CheckApproval)
	assert.Equal(t, fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: fixedClock{}.Now()}, *v.CheckApproval)
}

// The ui retries a call whose response it lost: the same answer again is the
// answer already recorded, and changes nothing.
func TestAnswerCheckApproval_TheSameAnswerAgainSucceeds(t *testing.T) {
	svc, id := approvalService(t, fix.StatusAwaitingApproval)
	_, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerReject, "alice")
	require.NoError(t, err)

	v, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerReject, "bob")

	require.NoError(t, err)
	assert.Equal(t, "alice", v.CheckApproval.AnsweredBy, "the first answer stands")
}

func TestAnswerCheckApproval_AnotherAnswerAfterOneIsRefused(t *testing.T) {
	svc, id := approvalService(t, fix.StatusAwaitingApproval)
	_, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerRun, "alice")
	require.NoError(t, err)

	_, err = svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerReject, "bob")

	require.ErrorIs(t, err, fixes.ErrCheckAlreadyAnswered)
	assert.EqualError(t, err, "the check approval of this fix was answered already: alice chose Run the check")
}

func TestAnswerCheckApproval_AFixThatDoesNotWaitIsRefused(t *testing.T) {
	svc, id := approvalService(t, fix.StatusVerifying)

	_, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswerRun, "alice")

	require.ErrorIs(t, err, fixes.ErrNotAwaitingApproval)
	assert.EqualError(t, err, "this fix does not wait for a check approval: it is verifying")
}

func TestAnswerCheckApproval_AnUnknownAnswerIsRefused(t *testing.T) {
	svc, id := approvalService(t, fix.StatusAwaitingApproval)

	_, err := svc.AnswerCheckApproval(ctx, id, fix.CheckAnswer("maybe"), "alice")

	require.ErrorIs(t, err, fixes.ErrInvalidCheckAnswer)
}

func TestAnswerCheckApproval_AnUnknownFixIsNotFound(t *testing.T) {
	svc, _ := approvalService(t, fix.StatusAwaitingApproval)

	_, err := svc.AnswerCheckApproval(ctx, "00000000-0000-0000-0000-000000000000", fix.CheckAnswerRun, "alice")

	require.ErrorIs(t, err, repository.ErrNotFound)
}
