package fix_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/agent-remediation/domain/fix"
	"github.com/carolsimone/continuo/pkg/domain/model"
)

// stored is the failure text of one fix row that worked two failing nodes:
// each node's failure line in the stored heal trigger (the second judged
// unfixable, so its verdict repeats the line), each node's outcome with its
// message, the reason the fix's release check failed and the check's own error.
func stored() fix.FailureText {
	return fix.FailureText{
		FixID:     "fix-1",
		ReleaseID: "rel-7",
		TriggerLines: []fix.TriggerLine{
			{NodeID: "model.p.orders", Excerpt: "column email = ann@acme.com is not unique"},
			{NodeID: "model.p.users", Excerpt: "connection refused", UnfixableDetail: "connection refused"},
		},
		Outcomes: map[string]fix.NodeOutcome{
			"model.p.orders": {Status: fix.StatusFailed, Reason: "tried 3 times; the last try failed: ann@acme.com", Code: model.HandoverReasonTriesSpent},
			"model.p.users":  {Status: fix.StatusSkipped, Reason: "connection refused", Code: model.HandoverReasonClassifierInfra},
		},
		VerifyError: "model.p.orders: column email = ann@acme.com is not unique",
		CheckErrors: []string{"model.p.orders: column email = ann@acme.com is not unique", ""},
	}
}

func TestFailureText_EraseNodesRemovesOnlyTheNamedNodesLineAndMessage(t *testing.T) {
	got, erased := stored().EraseNodes([]string{"model.p.orders"})

	assert.Equal(t, []fix.TriggerLine{
		{NodeID: "model.p.orders"},
		{NodeID: "model.p.users", Excerpt: "connection refused", UnfixableDetail: "connection refused"},
	}, got.TriggerLines, "the other node's line stays")
	assert.Equal(t, map[string]fix.NodeOutcome{
		"model.p.orders": {Status: fix.StatusFailed, Code: model.HandoverReasonTriesSpent},
		"model.p.users":  {Status: fix.StatusSkipped, Reason: "connection refused", Code: model.HandoverReasonClassifierInfra},
	}, got.Outcomes, "the named node keeps its status and code, the other node its message")
	assert.Empty(t, got.VerifyError, "why the fix's check failed can quote the node")
	assert.Equal(t, []string{"", ""}, got.CheckErrors)
	assert.Equal(t, "fix-1", got.FixID)
	assert.Equal(t, "rel-7", got.ReleaseID)
	assert.Equal(t, fix.Erased{FailureLines: 2, FailureMessages: 2}, erased,
		"one trigger line and one hand-over message; the verify error and one check error")
}

func TestFailureText_EraseAllRemovesEveryNodesLineAndMessage(t *testing.T) {
	got, erased := stored().EraseAll()

	assert.Equal(t, []fix.TriggerLine{{NodeID: "model.p.orders"}, {NodeID: "model.p.users"}}, got.TriggerLines)
	assert.Equal(t, map[string]fix.NodeOutcome{
		"model.p.orders": {Status: fix.StatusFailed, Code: model.HandoverReasonTriesSpent},
		"model.p.users":  {Status: fix.StatusSkipped, Code: model.HandoverReasonClassifierInfra},
	}, got.Outcomes)
	assert.Empty(t, got.VerifyError)
	assert.Equal(t, []string{"", ""}, got.CheckErrors)
	assert.Equal(t, fix.Erased{FailureLines: 4, FailureMessages: 2}, erased)
}

func TestFailureText_ASecondFailedLogErasureErasesNothing(t *testing.T) {
	once, _ := stored().EraseAll()
	twice, erased := once.EraseAll()

	assert.Equal(t, once, twice)
	assert.True(t, erased.IsZero())

	_, erased = once.EraseNodes([]string{"model.p.orders"})
	assert.True(t, erased.IsZero())
}

func TestFailureText_EraseNodesOfANodeTheRowNeverWorkedLeavesItsNodes(t *testing.T) {
	text := stored()
	text.VerifyError = ""
	text.CheckErrors = nil

	got, erased := text.EraseNodes([]string{"model.p.other"})

	assert.Equal(t, text, got)
	assert.True(t, erased.IsZero())
}

func TestFailureText_EraseDoesNotChangeTheTextItWasGiven(t *testing.T) {
	text := stored()

	_, _ = text.EraseAll()

	assert.Equal(t, stored(), text)
}

func TestErased_PlusAddsBothCounts(t *testing.T) {
	assert.Equal(t, fix.Erased{FailureLines: 3, FailureMessages: 5},
		fix.Erased{FailureLines: 1, FailureMessages: 2}.Plus(fix.Erased{FailureLines: 2, FailureMessages: 3}))
}
