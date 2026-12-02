package grpc_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	grpcadapter "github.com/carolsimone/continuo/agent-remediation/adapters/grpc"
	remediationv1 "github.com/carolsimone/continuo/agent-remediation/api/remediation/v1"
	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/agent-remediation/service/fixes"
)

func TestAnswerCheckApproval_PassesTheAnswerAndReturnsTheFix(t *testing.T) {
	at := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	svc := &fakeSvc{answerView: fix.View{
		ID:            "fix-1",
		Status:        fix.StatusAwaitingApproval,
		CheckApproval: &fix.CheckApproval{Answer: fix.CheckAnswerReject, AnsweredBy: "alice", AnsweredAt: at},
	}}
	srv := grpcadapter.NewFixesServer(svc)

	got, err := srv.AnswerCheckApproval(context.Background(), &remediationv1.AnswerCheckApprovalRequest{
		Id: "fix-1", Answer: remediationv1.CheckApprovalAnswer_CHECK_APPROVAL_ANSWER_REJECT, AnsweredBy: "alice",
	})

	require.NoError(t, err)
	assert.Equal(t, "fix-1", svc.lastAnswerID)
	assert.Equal(t, fix.CheckAnswerReject, svc.lastAnswer)
	assert.Equal(t, "alice", svc.lastAnswerBy)
	assert.Equal(t, "awaiting_approval", got.Status)
	require.NotNil(t, got.CheckApproval)
	assert.Equal(t, remediationv1.CheckApprovalAnswer_CHECK_APPROVAL_ANSWER_REJECT, got.CheckApproval.Answer)
	assert.Equal(t, "alice", got.CheckApproval.AnsweredBy)
	assert.Equal(t, "2026-12-02T10:00:00Z", got.CheckApproval.AnsweredAt)
}

func TestAnswerCheckApproval_RunCheckIsTheRunAnswer(t *testing.T) {
	svc := &fakeSvc{}
	srv := grpcadapter.NewFixesServer(svc)

	_, err := srv.AnswerCheckApproval(context.Background(), &remediationv1.AnswerCheckApprovalRequest{
		Id: "fix-1", Answer: remediationv1.CheckApprovalAnswer_CHECK_APPROVAL_ANSWER_RUN_CHECK,
	})

	require.NoError(t, err)
	assert.Equal(t, fix.CheckAnswerRun, svc.lastAnswer)
}

func TestAnswerCheckApproval_AnUnspecifiedAnswerIsInvalid(t *testing.T) {
	svc := &fakeSvc{}
	srv := grpcadapter.NewFixesServer(svc)

	_, err := srv.AnswerCheckApproval(context.Background(), &remediationv1.AnswerCheckApprovalRequest{Id: "fix-1"})

	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	assert.Empty(t, svc.lastAnswerID, "the service is not called")
}

func TestAnswerCheckApproval_MapsTheServiceErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{repository.ErrNotFound, codes.NotFound},
		{fmt.Errorf("%w: it is verifying", fixes.ErrNotAwaitingApproval), codes.FailedPrecondition},
		{fmt.Errorf("%w: alice chose run", fixes.ErrCheckAlreadyAnswered), codes.FailedPrecondition},
		{fixes.ErrInvalidCheckAnswer, codes.InvalidArgument},
	} {
		srv := grpcadapter.NewFixesServer(&fakeSvc{answerErr: tc.err})
		_, err := srv.AnswerCheckApproval(context.Background(), &remediationv1.AnswerCheckApprovalRequest{
			Id: "fix-1", Answer: remediationv1.CheckApprovalAnswer_CHECK_APPROVAL_ANSWER_RUN_CHECK,
		})
		assert.Equal(t, tc.code, status.Code(err), tc.err.Error())
		assert.Equal(t, tc.err.Error(), status.Convert(err).Message())
	}
}

// A fix with no answer carries no check_approval.
func TestGetFix_AFixWithNoAnswerHasNoCheckApproval(t *testing.T) {
	srv := grpcadapter.NewFixesServer(&fakeSvc{getView: fix.View{ID: "fix-1", Status: fix.StatusAwaitingApproval}})

	got, err := srv.GetFix(context.Background(), &remediationv1.GetFixRequest{Id: "fix-1"})

	require.NoError(t, err)
	assert.Nil(t, got.CheckApproval)
}
