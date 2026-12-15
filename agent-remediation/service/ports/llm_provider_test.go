package ports_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// A result that names how it ended keeps it, and one that names nothing is a
// fix with no refusal category.
func TestProposeResult_Ending(t *testing.T) {
	for _, tc := range []struct {
		res            ports.ProposeResult
		stop, category string
	}{
		{ports.ProposeResult{}, ports.StopToolUse, ports.RefusalNone},
		{ports.ProposeResult{StopReason: ports.StopRefusal, RefusalCategory: "bio"}, ports.StopRefusal, "bio"},
		{ports.ProposeResult{StopReason: ports.StopRefusal}, ports.StopRefusal, ports.RefusalNone},
	} {
		stop, category := tc.res.Ending()
		assert.Equal(t, tc.stop, stop)
		assert.Equal(t, tc.category, category)
	}
}

// An AnswerError stands for an answer with its model, tokens and stop reason,
// and no refusal category.
func TestAnswerError_Answer(t *testing.T) {
	err := &ports.AnswerError{StopReason: ports.StopEndTurn, Model: "m", Usage: ports.TokenUsage{Input: 3, Output: 4}, Detail: "d"}

	assert.Equal(t, ports.ProposeResult{
		Model: "m", Usage: ports.TokenUsage{Input: 3, Output: 4}, StopReason: ports.StopEndTurn, RefusalCategory: ports.RefusalNone,
	}, err.Answer())
	assert.Equal(t, "the model's answer ended with end_turn: d", err.Error())
}
