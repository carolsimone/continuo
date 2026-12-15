package openai

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func chunk(data string) string { return "data: " + data + "\n\n" }

func TestStreamTurn_TextAndToolCall(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer k", r.Header.Get("Authorization"))
		assert.Equal(t, "/v1/chat/completions", r.URL.Path)
		body, _ := io.ReadAll(r.Body)
		require.NoError(t, json.Unmarshal(body, &gotBody))
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, chunk(`{"choices":[{"delta":{"content":"Check"}}]}`))
		io.WriteString(w, chunk(`{"choices":[{"delta":{"content":"ing."}}]}`))
		io.WriteString(w, chunk(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"schedule_status","arguments":"{\"schedule-na"}}]}}]}`))
		io.WriteString(w, chunk(`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"me\":\"daily\"}"}}]}}]}`))
		io.WriteString(w, chunk(`{"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":17}}`))
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	p := NewProvider(srv.URL, "k", "gpt-test", srv.Client())
	var deltas []string
	res, err := p.StreamTurn(context.Background(), ports.TurnRequest{
		System: "sys",
		Messages: []domain.Message{
			{Role: domain.RoleUser, Content: domain.TextContent{Text: "how is daily?"}},
		},
		Tools: []ports.ToolDef{{
			Name: "schedule_status", Description: "d",
			Params: []ports.ToolParam{{Name: "schedule-name", Required: true}},
		}},
		MaxTokens: 1024,
	}, func(s string) { deltas = append(deltas, s) })
	require.NoError(t, err)

	assert.Equal(t, []string{"Check", "ing."}, deltas)
	assert.Equal(t, "Checking.", res.Text())
	require.Len(t, res.ToolCalls(), 1)
	assert.Equal(t, "call_1", res.ToolCalls()[0].ID)
	assert.Equal(t, map[string]string{"schedule-name": "daily"}, res.ToolCalls()[0].Args)
	assert.Equal(t, ports.StopToolUse, res.StopReason, "an answer with a tool call ended with tool_use")
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Equal(t, 42, res.Usage.InputTokens)
	assert.Equal(t, 17, res.Usage.OutputTokens)

	msgs := gotBody["messages"].([]any)
	first := msgs[0].(map[string]any)
	assert.Equal(t, "system", first["role"])
	assert.Equal(t, true, gotBody["stream"])
	tools := gotBody["tools"].([]any)
	fn := tools[0].(map[string]any)["function"].(map[string]any)
	assert.Equal(t, "schedule_status", fn["name"])
}

func TestStreamTurn_MapsToolHistory(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		require.NoError(t, json.Unmarshal(body, &gotBody))
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, chunk(`{"choices":[{"delta":{"content":"ok"},"finish_reason":null}]}`))
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	p := NewProvider(srv.URL, "k", "m", srv.Client())
	_, err := p.StreamTurn(context.Background(), ports.TurnRequest{
		Messages: []domain.Message{
			{Role: domain.RoleUser, Content: domain.TextContent{Text: "q"}},
			{Role: domain.RoleToolCall, Content: domain.ToolCallContent{CallID: "call_1", Tool: "schedule_status", Args: map[string]string{"schedule-name": "daily"}}},
			{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: "call_1", Output: `{"ok":1}`, IsError: false}},
		},
		MaxTokens: 10,
	}, func(string) {})
	require.NoError(t, err)

	msgs := gotBody["messages"].([]any)
	require.Len(t, msgs, 3) // user, assistant(tool_calls), tool
	m1 := msgs[1].(map[string]any)
	assert.Equal(t, "assistant", m1["role"])
	tc := m1["tool_calls"].([]any)[0].(map[string]any)
	assert.Equal(t, "call_1", tc["id"])
	m2 := msgs[2].(map[string]any)
	assert.Equal(t, "tool", m2["role"])
	assert.Equal(t, "call_1", m2["tool_call_id"])
}

// A repeated chat flag is offered to the model as an array of strings; every
// other parameter stays a string.
func TestToWireTools_ARepeatedParamIsAnArrayOfStrings(t *testing.T) {
	tools := toWireTools([]ports.ToolDef{{
		Name: "node_full-refresh",
		Params: []ports.ToolParam{
			{Name: "project", Required: true},
			{Name: "acknowledge", Description: "an object", Flag: true, Repeated: true},
		},
	}})
	raw, err := json.Marshal(tools[0].Function.Parameters)
	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"object","properties":{"acknowledge":{"type":"array","description":"an object","items":{"type":"string"}},"project":{"type":"string"}},"required":["project"]}`, string(raw))
}

// A list the model sends for a repeated parameter reaches ToolCall.Args as its
// JSON array, which the executor decodes into one value per item.
func TestParseToolArgs_KeepsAListAsItsJSONArray(t *testing.T) {
	args, err := parseToolArgs(`{"project":"finance","acknowledge":["bi.customer_report","bi.churn"]}`)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"project": "finance", "acknowledge": `["bi.customer_report","bi.churn"]`}, args)
}

// An answer with no tool call ended with end_turn, and names the configured
// model; a thinking row another provider wrote is not sent.
func TestStreamTurn_AnAnswerWithNoToolCallEndsTheTurn(t *testing.T) {
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		require.NoError(t, json.Unmarshal(body, &gotBody))
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, chunk(`{"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`))
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	p := NewProvider(srv.URL, "k", "gpt-test", srv.Client())
	res, err := p.StreamTurn(context.Background(), ports.TurnRequest{
		Messages: []domain.Message{
			{Role: domain.RoleUser, Content: domain.TextContent{Text: "q"}},
			{Role: domain.RoleThinking, Content: domain.ThinkingContent{Signature: "sig"}},
			{Role: domain.RoleAssistant, Content: domain.TextContent{Text: "a"}},
			{Role: domain.RoleUser, Content: domain.TextContent{Text: "q2"}},
		},
		MaxTokens: 10,
	}, func(string) {})
	require.NoError(t, err)

	assert.Equal(t, []domain.Content{domain.TextContent{Text: "ok"}}, res.Blocks)
	assert.Equal(t, ports.StopEndTurn, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Equal(t, "gpt-test", res.Model)
	msgs := gotBody["messages"].([]any)
	require.Len(t, msgs, 3, "user, assistant, user: the thinking row is left out")
}
