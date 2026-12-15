package anthropic

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// replay is a local server that answers every request with the recorded
// event stream testdata/<name>.sse, and keeps the last request's body and
// headers.
type replay struct {
	srv    *httptest.Server
	body   map[string]any
	header http.Header
}

func newReplay(t *testing.T, name string) *replay {
	t.Helper()
	stream, err := os.ReadFile(filepath.Join("testdata", name+".sse")) //nolint:gosec // G304: name is one of this file's fixed recording names under testdata
	require.NoError(t, err)
	r := &replay{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		raw, _ := io.ReadAll(req.Body)
		r.body = map[string]any{}
		assert.NoError(t, json.Unmarshal(raw, &r.body))
		r.header = req.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(stream)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

// turn sends one request with history through the adapter and returns the
// result, the text deltas it streamed and its error.
func (r *replay) turn(t *testing.T, history ...domain.Message) (*ports.TurnResult, []string, error) {
	t.Helper()
	if len(history) == 0 {
		history = []domain.Message{{Role: domain.RoleUser, Content: domain.TextContent{Text: "how is daily?"}}}
	}
	p := NewProvider(r.srv.URL, "k", "claude-opus-5-5", r.srv.Client())
	var deltas []string
	res, err := p.StreamTurn(context.Background(), ports.TurnRequest{
		System:   "sys",
		Messages: history,
		Tools: []ports.ToolDef{{
			Name: "schedule_status", Description: "d",
			Params: []ports.ToolParam{{Name: "name", Required: true}},
		}},
		MaxTokens: 16000,
	}, func(s string) { deltas = append(deltas, s) })
	return res, deltas, err
}

// Every request asks for adaptive thinking whose blocks the API drops,
// instead of rejecting the request, when their earlier history changed, under
// the beta that allows it, and for effort medium; the token limit is the one
// the request carries.
func TestStreamTurn_AsksForAdaptiveThinkingThatDropsAChangedBlock(t *testing.T) {
	r := newReplay(t, "summarized_thinking_then_answer")
	_, _, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, "thinking-binding-controls-2026-08-01", r.header.Get("anthropic-beta"))
	assert.Equal(t, map[string]any{
		"type":          "adaptive",
		"block_binding": map[string]any{"prefix_mismatch_behavior": "drop_block"},
	}, r.body["thinking"])
	assert.Equal(t, map[string]any{"effort": "medium"}, r.body["output_config"])
	assert.Equal(t, float64(16000), r.body["max_tokens"])
}

// The answer's blocks come back in the order the API sent them, thinking
// blocks with empty text included, each with its signature.
func TestStreamTurn_KeepsThinkingBlocksInTheirPlace(t *testing.T) {
	r := newReplay(t, "tool_call_after_thinking")
	res, deltas, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, []domain.Content{
		domain.ThinkingContent{Thinking: "", Signature: "EqQBCgIYAhIM1gbcDa9GJwZA2b3hGgxBdjrk"},
		domain.TextContent{Text: "Let me check the schedule."},
		domain.ThinkingContent{Thinking: "", Signature: "ErUBCkgIAxABGAIiQK9mZ0dGXDFxUmlxdGp4"},
		domain.ToolCallContent{CallID: "toolu_01", Tool: "schedule_status", Args: map[string]string{"name": "daily"}},
	}, res.Blocks)
	assert.Equal(t, []string{"Let me check ", "the schedule."}, deltas)
	assert.Equal(t, ports.StopToolUse, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Equal(t, "claude-opus-5-5", res.Model)
	assert.Equal(t, 1200, res.Usage.InputTokens)
	assert.Equal(t, 210, res.Usage.OutputTokens)
}

// A thinking block that carries a summary keeps its text, and its text is
// never streamed as the answer's.
func TestStreamTurn_KeepsTheTextOfASummarizedThinkingBlock(t *testing.T) {
	r := newReplay(t, "summarized_thinking_then_answer")
	res, deltas, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, []domain.Content{
		domain.ThinkingContent{Thinking: "The run failed on one node.", Signature: "EqQBCgIYAhIMc3VtbWFyeQ"},
		domain.TextContent{Text: "One node failed."},
	}, res.Blocks)
	assert.Equal(t, []string{"One node failed."}, deltas)
	assert.Equal(t, ports.StopEndTurn, res.StopReason)
}

// Stored thinking rows go back in the same place, unchanged: an empty
// thinking text is sent as an empty string, and no thinking block carries a
// cache breakpoint.
func TestStreamTurn_SendsThinkingBlocksBackUnchangedInPlace(t *testing.T) {
	r := newReplay(t, "summarized_thinking_then_answer")
	_, _, err := r.turn(t,
		domain.Message{Role: domain.RoleUser, Content: domain.TextContent{Text: "how is daily?"}},
		domain.Message{Role: domain.RoleThinking, Content: domain.ThinkingContent{Thinking: "", Signature: "sig-1"}},
		domain.Message{Role: domain.RoleAssistant, Content: domain.TextContent{Text: "Let me check."}},
		domain.Message{Role: domain.RoleThinking, Content: domain.ThinkingContent{Thinking: "a summary", Signature: "sig-2"}},
		domain.Message{Role: domain.RoleToolCall, Content: domain.ToolCallContent{CallID: "toolu_01", Tool: "schedule_status", Args: map[string]string{"name": "daily"}}},
		domain.Message{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: "toolu_01", Output: "ok"}},
	)
	require.NoError(t, err)

	msgs := r.body["messages"].([]any)
	require.Len(t, msgs, 3)
	answer := msgs[1].(map[string]any)
	assert.Equal(t, "assistant", answer["role"])
	assert.Equal(t, []any{
		map[string]any{"type": "thinking", "thinking": "", "signature": "sig-1"},
		map[string]any{"type": "text", "text": "Let me check."},
		map[string]any{"type": "thinking", "thinking": "a summary", "signature": "sig-2"},
		map[string]any{"type": "tool_use", "id": "toolu_01", "name": "schedule_status", "input": map[string]any{"name": "daily"}},
	}, answer["content"])
}

// The conversation breakpoint skips a thinking block at the end of the last
// message, which the API does not let carry one.
func TestMarkConversationBreakpoint_SkipsAThinkingBlock(t *testing.T) {
	empty := ""
	msgs := []wireMessage{{Role: "assistant", Content: []wireBlock{
		{Type: "text", Text: "a"},
		{Type: "thinking", Thinking: &empty, Signature: "s"},
	}}}
	markConversationBreakpoint(msgs)
	assert.NotNil(t, msgs[0].Content[0].CacheControl)
	assert.Nil(t, msgs[0].Content[1].CacheControl)
}

// A refusal before any output is a result with no blocks, the refusal
// category the API gave, and nothing streamed.
func TestStreamTurn_ARefusalBeforeAnyOutputIsAResult(t *testing.T) {
	r := newReplay(t, "refusal_before_output_cyber")
	res, deltas, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, ports.StopRefusal, res.StopReason)
	assert.Equal(t, "cyber", res.RefusalCategory)
	assert.Empty(t, res.Blocks)
	assert.Empty(t, deltas)
}

// A refusal in the middle of an answer keeps none of its blocks, even a tool
// call whose input it left incomplete.
func TestStreamTurn_ARefusalMidStreamKeepsNoBlock(t *testing.T) {
	r := newReplay(t, "refusal_mid_stream_bio")
	res, deltas, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, ports.StopRefusal, res.StopReason)
	assert.Equal(t, "bio", res.RefusalCategory)
	assert.Empty(t, res.Blocks)
	assert.Equal(t, []string{"Here is how "}, deltas, "the text already streamed is the UI's to drop")
}

// A refusal that names no category has the category none.
func TestStreamTurn_ARefusalWithNoCategoryIsNone(t *testing.T) {
	r := newReplay(t, "refusal_mid_stream_no_details")
	res, _, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, ports.StopRefusal, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Empty(t, res.Blocks)
}

// A cut-off answer keeps its blocks as they came, except the tool call it
// did not complete.
func TestStreamTurn_ACutOffAnswerLeavesOutItsIncompleteToolCall(t *testing.T) {
	r := newReplay(t, "cut_off")
	res, _, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, ports.StopMaxTokens, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Equal(t, []domain.Content{
		domain.ThinkingContent{Signature: "EqQBCgIYAhIMY3V0b2Zm"},
		domain.TextContent{Text: "The long list starts here"},
	}, res.Blocks)
}

// A thinking block the token limit cut off before its signature arrived is
// left out: without a signature the API cannot read it back.
func TestStreamTurn_ACutOffAnswerLeavesOutAThinkingBlockWithNoSignature(t *testing.T) {
	r := newReplay(t, "cut_off_in_thinking")
	res, _, err := r.turn(t)
	require.NoError(t, err)

	assert.Equal(t, ports.StopMaxTokens, res.StopReason)
	assert.Empty(t, res.Blocks)
}

// An error event in the stream fails the call, and so does a stream that
// ends before message_stop: neither answer is complete.
func TestStreamTurn_AStreamThatFailsOrEndsEarlyIsAnError(t *testing.T) {
	r := newReplay(t, "overloaded_mid_stream")
	_, _, err := r.turn(t)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "overloaded_error")

	r = newReplay(t, "broken_before_message_stop")
	_, _, err = r.turn(t)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "message_stop")
}
