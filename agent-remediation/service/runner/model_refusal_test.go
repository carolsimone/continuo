package runner_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/agent-remediation/domain/flow"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/domain/remediation"
	"github.com/carolsimone/continuo/agent-remediation/serialization"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// refusal is the model provider declining a request, with the category cyber.
func refusal(prompt.ProposeRequest) ports.ProposeResult {
	return ports.ProposeResult{
		Model:           "claude-test",
		Usage:           ports.TokenUsage{Input: 100},
		StopReason:      ports.StopRefusal,
		RefusalCategory: "cyber",
	}
}

// refusedOutcome is how a node whose prompt the provider refused with the
// category cyber ends.
var refusedOutcome = fix.NodeOutcome{
	Status: fix.StatusSkipped,
	Reason: "the model provider refused the request for a fix of this node (refusal category: cyber)",
	Code:   model.HandoverReasonModelRefused,
}

// refusingFor answers a request about the node's file with a refusal, and
// every other request with the compile fix.
func refusingFor(node string) func(prompt.ProposeRequest) ports.ProposeResult {
	return func(req prompt.ProposeRequest) ports.ProposeResult {
		if strings.Contains(req.User, "services/"+node+"/") {
			return refusal(req)
		}
		return fixAnswer(req)
	}
}

// requestsAbout counts the model requests about the node's file.
func (l *scriptedLLM) requestsAbout(node string) int {
	n := 0
	for _, r := range l.all() {
		if strings.Contains(r.User, "services/"+node+"/") {
			n++
		}
	}
	return n
}

// A Model refusal hands the refused cluster over with model_refused at once,
// with no second request, while the try's other clusters go on, and no later
// try reaches the refused node again.
func TestRunner_AModelRefusalHandsTheClusterOver(t *testing.T) {
	h := newHarness(t, withTries(2))
	h.llm.answer = refusingFor("svc-a")
	id := h.accept(trigger("compile", compileNode("svc-a"), compileNode("svc-b")))

	require.NoError(t, h.runner.Drive(ctx, id))

	refused := h.clusterFor(id, 1, "svc-a")
	assert.Equal(t, remediation.ClusterHandedOver, refused.Status)
	assert.Equal(t, &refusedOutcome, refused.Outcome)
	assert.Equal(t, remediation.ClusterChecked, h.clusterFor(id, 1, "svc-b").Status, "the other cluster goes on")
	assert.Equal(t, 1, h.llm.requestsAbout("svc-a"), "a refusal is not sent again")
	assert.Equal(t, map[string]fix.NodeOutcome{
		"svc-a": refusedOutcome,
		"svc-b": {Status: fix.StatusVerifying},
	}, h.fixRow(1).Fix.NodeOutcomes)

	rows := h.stepRows(id, 1, refused.Cluster)
	require.Len(t, rows["dbt-compile"], 1)
	row := rows["dbt-compile"][0]
	assert.Equal(t, remediation.StepDone, row.Status, "a refusal is no step failure")
	assert.Equal(t, "claude-test", row.Model)
	assert.Equal(t, 100, row.TokensIn)
	rec, err := serialization.DecodeRecord[serialization.PromptRecord](row.Output)
	require.NoError(t, err)
	require.NotNil(t, rec.LastAnswer, "the row stores the request and the answer")
	assert.Equal(t, ports.StopRefusal, rec.LastAnswer.StopReason)
	assert.Equal(t, "cyber", rec.LastAnswer.RefusalCategory)
	assert.Empty(t, rec.Draft.Edits)

	h.failGate(id, "svc-b")

	assert.Equal(t, 1, h.llm.requestsAbout("svc-a"), "the next try does not reach the refused node")
	assert.Equal(t, &refusedOutcome, h.clusterFor(id, 2, "svc-a").Outcome)
}

// A refusal of a revision hands the cluster over the same way as a refusal
// of its first draft.
func TestRunner_ARefusedRevisionHandsTheClusterOver(t *testing.T) {
	h := newHarness(t, withDrafts(2))
	answersInTurn(h, lowConfidence, refusal)
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.NoError(t, h.runner.Drive(ctx, id))

	c := h.cluster(id, 1, 1)
	assert.Equal(t, 2, c.Draft)
	assert.Equal(t, remediation.ClusterHandedOver, c.Status)
	assert.Equal(t, &refusedOutcome, c.Outcome)
	assert.Equal(t, 2, h.llm.calls())
	assert.Equal(t, handedOverOf(id, 1, 1, handedOverNode("svc-a", refusedOutcome)), h.handedOverEvent())
}

// A refusal with no category names none in its outcome.
func TestRunner_ARefusalWithNoCategorySaysSo(t *testing.T) {
	h := newHarness(t)
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		r := refusal(req)
		r.RefusalCategory = ports.RefusalNone
		return r
	}
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, "the model provider refused the request for a fix of this node (no refusal category)",
		h.cluster(id, 1, 1).Outcome.Reason)
}

// A prompt step that runs again after its commit was lost is answered by the
// response cache, which kept the refusal, so the model is not asked again.
func TestRunner_ARefusalIsReplayedFromTheCache(t *testing.T) {
	h := newHarness(t)
	h.llm.answer = refusal
	h.llm.onCall = func(n int) {
		if n == 1 {
			h.store.FailNextCommit()
		}
	}
	id := h.accept(trigger("compile", compileNode("svc-a")))

	require.Error(t, h.runner.Drive(ctx, id), "the prompt step's commit fails after the refusal")
	require.NoError(t, h.runner.Drive(ctx, id))

	assert.Equal(t, 1, h.llm.calls())
	assert.Equal(t, &refusedOutcome, h.cluster(id, 1, 1).Outcome)
}

// A refused shared-upstream cluster falls back to its members, which are
// worked on their own, and keeps the refusal as the cause of its fall back,
// which no member takes. A later try opens the upstream cluster already fallen
// back, with the refusal, and works its members on their own again, so the
// upstream request is never sent again.
func TestRunner_ARefusedSharedUpstreamIsNotAskedAgainInALaterTry(t *testing.T) {
	h := newHarness(t, withTries(3))
	h.source.files["services/core/models/base.sql"] = "select 1"
	h.bundle.nodes = map[string]ports.CandidateSource{"model.core.base": {RawCode: "select 1", Runtime: ports.RuntimeDbt}}
	h.llm.answer = func(req prompt.ProposeRequest) ports.ProposeResult {
		if strings.HasPrefix(req.User, "Upstream node:") {
			return refusal(req)
		}
		return fixAnswer(req)
	}
	ancestor := remediation.ChangedAncestor{NodeID: "model.core.base", FilePath: "models/base.sql", Project: "core", Depth: 1}
	a, b := compileNode("svc-a"), compileNode("svc-b")
	a.ErrorSignature, b.ErrorSignature = "sig-shared", "sig-shared"
	a.ChangedAncestors = []remediation.ChangedAncestor{ancestor}
	b.ChangedAncestors = []remediation.ChangedAncestor{ancestor}
	id := h.accept(trigger("compile", a, b))
	upstreamRequests := func() int {
		n := 0
		for _, r := range h.llm.all() {
			if strings.HasPrefix(r.User, "Upstream node:") {
				n++
			}
		}
		return n
	}

	require.NoError(t, h.runner.Drive(ctx, id))

	upstream := h.clusterFor(id, 1, "model.core.base")
	assert.Equal(t, remediation.ClusterFellBack, upstream.Status)
	require.NotNil(t, upstream.Outcome, "the refusal is the cause of the fall back")
	assert.Equal(t, model.HandoverReasonModelRefused, upstream.Outcome.Code)
	assert.Equal(t, map[string]fix.NodeOutcome{
		"svc-a": {Status: fix.StatusVerifying},
		"svc-b": {Status: fix.StatusVerifying},
	}, h.fixRow(1).Fix.NodeOutcomes, "no member takes the refusal")
	require.Equal(t, 1, upstreamRequests())

	for try := 2; try <= 3; try++ {
		h.failGate(id, "svc-a")
		require.NoError(t, h.drive(id))

		carried := h.clusterFor(id, try, "model.core.base")
		assert.Equal(t, remediation.ClusterFellBack, carried.Status, "try %d", try)
		assert.Equal(t, upstream.Outcome, carried.Outcome, "try %d", try)
		assert.Empty(t, h.stepRows(id, try, carried.Cluster), "try %d runs no step of the refused cluster", try)
		for _, m := range []string{"svc-a", "svc-b"} {
			c := h.clusterFor(id, try, m)
			assert.Equal(t, flow.ClusterSingle, c.Kind, "try %d", try)
			assert.Equal(t, remediation.ClusterChecked, c.Status, "try %d", try)
		}
		assert.Equal(t, map[string]fix.NodeOutcome{
			"svc-a": {Status: fix.StatusVerifying},
			"svc-b": {Status: fix.StatusVerifying},
		}, h.fixRow(try).Fix.NodeOutcomes, "try %d", try)
		assert.Equal(t, 1, upstreamRequests(), "try %d does not ask about the refused upstream", try)
	}
}
