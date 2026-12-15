package anthropic

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
)

// benchAnswer is one streamed answer as the current models send it: an empty
// thinking block with its signature, a text block of 40 deltas, and a call of
// a tool.
func benchAnswer() string {
	var b strings.Builder
	b.WriteString(sse("message_start", `{"type":"message_start","message":{"model":"claude-opus-5-5","usage":{"input_tokens":4200,"output_tokens":1,"cache_read_input_tokens":9000}}}`))
	b.WriteString(sse("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}`))
	b.WriteString(sse("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"`+strings.Repeat("Q", 400)+`"}}`))
	b.WriteString(sse("content_block_stop", `{"type":"content_block_stop","index":0}`))
	b.WriteString(sse("content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}`))
	for range 40 {
		b.WriteString(sse("content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"a few words "}}`))
	}
	b.WriteString(sse("content_block_stop", `{"type":"content_block_stop","index":1}`))
	b.WriteString(sse("content_block_start", `{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"schedule_status","input":{}}}`))
	b.WriteString(sse("content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"schedule-name\":\"daily\"}"}}`))
	b.WriteString(sse("content_block_stop", `{"type":"content_block_stop","index":2}`))
	b.WriteString(sse("message_delta", `{"type":"message_delta","delta":{"type":"message_delta","stop_reason":"tool_use"},"usage":{"output_tokens":300}}`))
	b.WriteString(sse("message_stop", `{"type":"message_stop"}`))
	return b.String()
}

// benchThread is a thread of 10 answered questions, each with one tool call
// and its result.
func benchThread() []domain.Message {
	var msgs []domain.Message
	for i := range 10 {
		id := fmt.Sprintf("toolu_%d", i)
		msgs = append(msgs,
			domain.Message{Role: domain.RoleUser, Content: domain.TextContent{Text: "how did the daily schedule run today?"}},
			domain.Message{Role: domain.RoleToolCall, Content: domain.ToolCallContent{CallID: id, Tool: "schedule_status", Args: map[string]string{"schedule-name": "daily"}}},
			domain.Message{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: id, Output: strings.Repeat(`{"task":"ok"}`, 50)}},
			domain.Message{Role: domain.RoleAssistant, Content: domain.TextContent{Text: strings.Repeat("It ran fine. ", 20)}},
		)
	}
	return msgs
}

// BenchmarkStreamTurn times one provider call of a 40-message thread against
// a local server that streams a thinking block, text and a tool call: building
// the request body and reading the answer.
//
//	cd agent-chat && go test ./adapters/anthropic/ -run '^$' -bench BenchmarkStreamTurn -count 10 -benchmem
func BenchmarkStreamTurn(b *testing.B) {
	answer := benchAnswer()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, answer)
	}))
	defer srv.Close()

	p := NewProvider(srv.URL, "k", "claude-opus-5-5", srv.Client())
	req := ports.TurnRequest{
		System:   strings.Repeat("You answer questions about continuo. ", 50),
		Messages: benchThread(),
		Tools: []ports.ToolDef{{
			Name: "schedule_status", Description: "Show a schedule's latest run.",
			Params: []ports.ToolParam{{Name: "schedule-name", Required: true}},
		}},
		MaxTokens: 4096,
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := p.StreamTurn(context.Background(), req, func(string) {}); err != nil {
			b.Fatal(err)
		}
	}
}
