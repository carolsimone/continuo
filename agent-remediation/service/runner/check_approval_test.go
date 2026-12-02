package runner_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// withCheckApproval asks a person to approve each fix's release check before
// it runs, as agentRemediation.approveBeforeCheck does.
func withCheckApproval() option { return func(h *harness) { h.checkApproval = true } }

// answerCheck records a person's answer to the try's waiting fix row, as the
// gRPC AnswerCheckApproval call does.
func (h *harness) answerCheck(try int, answer fix.CheckAnswer, by string) {
	h.t.Helper()
	hit, err := h.store.FixRepository().AnswerCheckApproval(ctx, h.fixRow(try).ID,
		fix.CheckApproval{Answer: answer, AnsweredBy: by, AnsweredAt: h.clock.Now()})
	require.NoError(h.t, err)
	require.True(h.t, hit, "the try's row waits for its answer")
}

// waitingTry drives a one-node compile remediation until its try waits for
// the person's answer.
func (h *harness) waitingTry() uuid.UUID {
	h.t.Helper()
	id := h.accept(trigger("compile", compileNode("svc-a")))
	require.NoError(h.t, h.runner.Drive(ctx, id))
	require.Equal(h.t, remediation.TryAwaitingApproval, h.try(id, 1).Status)
	return id
}

// With check approval on, a try whose drafts passed every check waits for a
// person before its release check runs: nothing is submitted, the fix row
// shows the drafts, and neither a later drive nor the passing of time ends it.
func TestRunner_WithCheckApprovalTheTryWaitsForAPerson(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Empty(t, h.checks.requests(), "no release check runs before a person answers")
	stored := h.fixRow(1)
	p := stored.Fix
	assert.Equal(t, fix.StatusAwaitingApproval, p.Status)
	assert.Equal(t, map[string]fix.NodeOutcome{"svc-a": {Status: fix.StatusAwaitingApproval}}, p.NodeOutcomes)
	assert.Equal(t, []fix.FileEdit{{
		Path:          "services/svc-a/models/orders.sql",
		ContentURI:    "s3://artifacts/proposed-fix/rel-1/svc-a/round-1/try-1.source.sql",
		DiffURI:       "s3://artifacts/proposed-fix/rel-1/svc-a/round-1/try-1.source.diff",
		TargetNodeID:  "svc-a",
		MemberNodeIDs: []string{"svc-a"},
	}}, p.Edits)
	assert.Contains(t, p.Rationale, "fixed the select")
	assert.Equal(t, fix.ConfidenceHigh, p.Confidence)
	assert.Equal(t, repoName, p.Repo)
	assert.Equal(t, commitSHA, p.CommitSHA)
	assert.True(t, p.SourceResolved)
	assert.Empty(t, p.ReleaseChecks)
	assert.Nil(t, stored.CheckApproval, "nobody has answered yet")
	assert.Equal(t, remediation.TryAwaitingApproval, h.try(id, 1).Status)
	assert.Equal(t, remediation.StatusRunning, h.remediation(id).Status)
	assert.Empty(t, h.flowRows(id, 1)["release_check"], "the gate has not run")

	h.clock.set(t0.Add(48 * time.Hour))
	require.NoError(t, h.drive(id), "a drive of a try that waits does nothing")
	assert.Empty(t, h.checks.requests())
	assert.Equal(t, remediation.TryAwaitingApproval, h.try(id, 1).Status, "the wait has no deadline")
	assert.Equal(t, remediation.StatusRunning, h.remediation(id).Status)
	assert.Equal(t, fix.StatusAwaitingApproval, h.fixRow(1).Fix.Status)
}

// Run the check submits the try's release check, and the remediation goes on
// as it does with no approval: the gate's pass proposes the fix. The row keeps
// who approved it.
func TestRunner_RunTheCheckSubmitsTheReleaseCheck(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()

	h.answerCheck(1, fix.CheckAnswerRun, "alice")
	require.NoError(t, h.drive(id))

	checks := h.checks.requests()
	require.Len(t, checks, 1)
	assert.Equal(t, svcACheck1, checks[0].CheckID)
	stored := h.fixRow(1)
	assert.Equal(t, fix.StatusVerifying, stored.Fix.Status)
	assert.Equal(t, []fix.ReleaseCheck{{Project: "svc-a", Kind: "dbt", CheckID: svcACheck1, Phase: fix.PhaseQueued}}, stored.Fix.ReleaseChecks)
	assert.Equal(t, remediation.TryVerifying, h.try(id, 1).Status)
	require.NotNil(t, stored.CheckApproval)
	assert.Equal(t, fix.CheckApproval{Answer: fix.CheckAnswerRun, AnsweredBy: "alice", AnsweredAt: t0}, *stored.CheckApproval)

	h.checks.answer(fix.PhasePassed, nil)
	require.NoError(t, h.poll(id))

	stored = h.fixRow(1)
	assert.Equal(t, fix.StatusProposed, stored.Fix.Status)
	require.NotNil(t, stored.CheckApproval, "the approval stays on the proposed fix")
	assert.Equal(t, fix.CheckAnswerRun, stored.CheckApproval.Answer)
	assert.Len(t, h.proposedEvents(), 1)
	assert.Equal(t, remediation.StatusDone, h.remediation(id).Status)
}

// Reject ends the remediation: no release check runs, each node the drafts
// cover is handed over with check_rejected, and the row keeps the rejected
// drafts and who rejected them.
func TestRunner_RejectHandsTheNodesOverWithCheckRejected(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()

	h.answerCheck(1, fix.CheckAnswerReject, "alice")
	require.NoError(t, h.drive(id))

	assert.Empty(t, h.checks.requests(), "a rejected check never runs")
	stored := h.fixRow(1)
	rejected := fix.NodeOutcome{Status: fix.StatusFailed, Reason: "alice rejected the release check of the fix", Code: model.HandoverReasonCheckRejected}
	assert.Equal(t, fix.StatusFailed, stored.Fix.Status)
	assert.Equal(t, map[string]fix.NodeOutcome{"svc-a": rejected}, stored.Fix.NodeOutcomes)
	assert.Len(t, stored.Fix.Edits, 1, "the row keeps the drafts a person rejected")
	assert.Contains(t, stored.Fix.Rationale, "fixed the select")
	require.NotNil(t, stored.CheckApproval)
	assert.Equal(t, fix.CheckAnswerReject, stored.CheckApproval.Answer)
	assert.Equal(t, remediation.TryFailed, h.try(id, 1).Status)
	assert.Len(t, h.store.Tries(id), 1, "no next try opens")
	assert.Equal(t, remediation.StatusDone, h.remediation(id).Status)
	assert.Equal(t, handedOverOf(id, 1, 1, handedOverNode("svc-a", rejected)), h.handedOverEvent())
	h.requireHandOverRow(id, 1)
}

// A later round is shown that a person rejected the drafts: the try's gate row
// records the rejection as its finding, as a gate that refused at submit does.
func TestRunner_RejectIsShownToLaterTriesAsTheGateFinding(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()

	h.answerCheck(1, fix.CheckAnswerReject, "alice")
	require.NoError(t, h.drive(id))

	rows := h.flowRows(id, 1)["release_check"]
	require.Len(t, rows, 1)
	assert.Equal(t, remediation.StepDone, rows[0].Status)
	tries, err := h.store.RemediationRepository().ListTriesOfRelease(ctx, h.remediation(id).TenantID, h.remediation(id).ReleaseID)
	require.NoError(t, err)
	require.Len(t, tries, 1)
	rec, err := serialization.TryRecordOf(tries[0])
	require.NoError(t, err)
	assert.Equal(t, []remediation.Finding{{Code: string(model.HandoverReasonCheckRejected), Message: "alice rejected the release check of the fix"}}, rec.Gate)
}

// A person who left no name is still named in the message, as a person.
func TestRunner_RejectByNoNameSaysAPersonRejectedIt(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()

	h.answerCheck(1, fix.CheckAnswerReject, "")
	require.NoError(t, h.drive(id))

	assert.Equal(t, "a person rejected the release check of the fix", h.fixRow(1).Fix.NodeOutcomes["svc-a"].Reason)
}

// The waiting try lives in the store, so a runner built after a restart acts
// on the answer.
func TestRunner_AWaitingTrySurvivesARestart(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()

	h.answerCheck(1, fix.CheckAnswerRun, "alice")
	h.runner = h.runnerOver(h.files)
	require.NoError(t, h.drive(id))

	require.Len(t, h.checks.requests(), 1)
	assert.Equal(t, remediation.TryVerifying, h.try(id, 1).Status)
}

// With check approval off, the drafts go straight to their release check.
func TestRunner_WithoutCheckApprovalTheGateRunsAtOnce(t *testing.T) {
	h := newHarness(t)
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Len(t, h.checks.requests(), 1)
	assert.Equal(t, fix.StatusVerifying, h.fixRow(1).Fix.Status)
	assert.Nil(t, h.fixRow(1).CheckApproval)
}

// A remediation that stops as a system failure after its try's check approval
// was answered fails the try's waiting row, keeping the answer; a redrive puts
// the row back to waiting, and the next drive acts on the answer.
func TestRunner_ARedriveOfAnAnsweredTryActsOnTheAnswer(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()
	h.answerCheck(1, fix.CheckAnswerRun, "alice")
	waiting := h.fixRow(1).Fix
	h.failGateSubmits(id, 5)
	h.checks.mu.Lock()
	h.checks.submitErr = nil
	h.checks.mu.Unlock()
	require.NoError(t, h.drive(id), "the drive ends the stuck remediation")
	require.Equal(t, remediation.StatusSystemFailure, h.remediation(id).Status)
	require.Equal(t, remediation.TryAwaitingApproval, h.try(id, 1).Status)
	failed := h.fixRow(1)
	assert.Equal(t, fix.StatusFailed, failed.Fix.Status)
	assert.Contains(t, failed.VerifyError, "dead-lettered as remediation")
	assert.Equal(t, map[string]fix.NodeOutcome{"svc-a": {Status: fix.StatusFailed}}, failed.Fix.NodeOutcomes)
	require.NotNil(t, failed.CheckApproval, "the answer stays on the failed row")
	dls := h.deadLetters()
	require.Len(t, dls, 1)

	h.redrive(dls[0], "2-0")

	row := h.fixRow(1)
	assert.Equal(t, fix.StatusAwaitingApproval, row.Fix.Status)
	assert.Empty(t, row.VerifyError)
	assert.Equal(t, waiting.NodeOutcomes, row.Fix.NodeOutcomes)
	assert.Equal(t, waiting.Edits, row.Fix.Edits)
	require.NotNil(t, row.CheckApproval)
	assert.Equal(t, fix.CheckAnswerRun, row.CheckApproval.Answer)

	require.NoError(t, h.drive(id))

	require.Len(t, h.checks.requests(), 1)
	assert.Equal(t, remediation.TryVerifying, h.try(id, 1).Status)
	assert.Equal(t, fix.StatusVerifying, h.fixRow(1).Fix.Status)
}

// The worker never claims a try that waits with no answer, and claims it once
// a person answered.
func TestWorker_ClaimsAWaitingTryOnlyOnceAnswered(t *testing.T) {
	h := newHarness(t, withCheckApproval())
	id := h.waitingTry()
	repo := h.store.RemediationRepository()
	require.NoError(t, repo.ReleaseLease(ctx, id, workerOwner))

	_, found, err := repo.ClaimNext(ctx, workerOwner, h.clock.Now(), lease)
	require.NoError(t, err)
	assert.False(t, found, "nothing to do before a person answers")

	h.answerCheck(1, fix.CheckAnswerReject, "alice")
	claimed, found, err := repo.ClaimNext(ctx, workerOwner, h.clock.Now(), lease)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, id, claimed)
}

// A gate that refuses, at submit, the drafts a person let run keeps them on the
// try's failed row, beside the answer, so the row still shows what was
// approved. The next try waits for its own check approval.
func TestRunner_AGateRefusalAfterRunTheCheckKeepsTheApprovedDrafts(t *testing.T) {
	h := newHarness(t, withCheckApproval(), withoutCrossClusterChecks())
	h.twoEditsOfOneFile()
	id := h.accept(crossClusterTrigger())
	require.NoError(t, h.runner.Drive(ctx, id))
	require.Equal(t, remediation.TryAwaitingApproval, h.try(id, 1).Status)
	waiting := h.fixRow(1).Fix
	require.NotEmpty(t, waiting.Edits)
	h.answerCheck(1, fix.CheckAnswerRun, "alice")

	require.NoError(t, h.drive(id))

	const reason = "two edits change the same file: services/core/models/base.sql"
	refused := fix.NodeOutcome{Status: fix.StatusFailed, Reason: reason, Code: model.HandoverReasonUnverifiableEdits}
	stored := h.fixRow(1)
	assert.Equal(t, fix.StatusFailed, stored.Fix.Status)
	assert.Equal(t, reason, stored.Fix.Rationale, "the next try is shown why the gate refused")
	assert.Equal(t, map[string]fix.NodeOutcome{"svc-a": refused, "core": refused}, stored.Fix.NodeOutcomes)
	assert.Equal(t, waiting.Edits, stored.Fix.Edits, "the row keeps the drafts alice let run")
	require.NotNil(t, stored.CheckApproval)
	assert.Equal(t, fix.CheckAnswerRun, stored.CheckApproval.Answer)
	assert.Empty(t, h.checks.requests())
	assert.Equal(t, remediation.TryFailed, h.try(id, 1).Status)
	assert.Equal(t, remediation.TryAwaitingApproval, h.try(id, 2).Status, "the next try waits for its own answer")
}
