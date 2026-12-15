package llm_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/agent-remediation/adapters/llm"
)

// BenchmarkAnthropicPropose times one Propose call of the Anthropic adapter
// against a local server, from the request to the parsed fix, for an answer
// whose proposed_content is 10 KiB and 100 KiB: a small file and a large one
// of the files a fix rewrites whole. The server answers a request that asks
// for a stream with the answer as server-sent events, its tool input cut in
// pieces of 64 bytes as the API sends them, and any other request with the
// answer as one JSON body, so the benchmark runs on either form of the
// adapter.
//
// Run it with:
//
//	cd agent-remediation && go test ./adapters/llm/ -run '^$' -bench BenchmarkAnthropicPropose -count 10 -benchmem
func BenchmarkAnthropicPropose(b *testing.B) {
	for _, size := range []int{10 << 10, 100 << 10} {
		b.Run(fmt.Sprintf("content=%dKiB", size>>10), func(b *testing.B) {
			input := map[string]string{
				"target_file":      "models/orders.sql",
				"proposed_content": strings.Repeat("select id from orders\n", size/22+1)[:size],
				"rationale":        "The column was renamed upstream.",
				"confidence":       "high",
			}
			srv := httptest.NewServer(benchAnswer(b, input))
			defer srv.Close()
			provider, err := llm.NewProvider("anthropic", "k", "claude-opus-5-5", srv.URL, srv.Client())
			if err != nil {
				b.Fatal(err)
			}
			req := buildTestProposeRequest()
			ctx := context.Background()
			b.ResetTimer()
			for b.Loop() {
				res, err := provider.Propose(ctx, req)
				if err != nil {
					b.Fatal(err)
				}
				if len(res.ProposedContent) != size {
					b.Fatalf("proposed_content is %d bytes, want %d", len(res.ProposedContent), size)
				}
			}
		})
	}
}

// benchAnswer answers every request with a propose_fix call whose input is
// input: as a stream of server-sent events when the request body sets stream,
// as one JSON message otherwise.
func benchAnswer(b *testing.B, input map[string]string) http.HandlerFunc {
	raw, err := json.Marshal(input)
	if err != nil {
		b.Fatal(err)
	}
	message, err := json.Marshal(map[string]any{
		"id": "msg_bench", "type": "message", "role": "assistant", "model": "claude-opus-5-5",
		"content":     []any{map[string]any{"type": "tool_use", "id": "toolu_1", "name": "propose_fix", "input": json.RawMessage(raw)}},
		"stop_reason": "tool_use",
		"usage":       map[string]int{"input_tokens": 1000, "output_tokens": 500},
	})
	if err != nil {
		b.Fatal(err)
	}
	stream := benchEvents(b, string(raw))
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var probe struct {
			Stream bool `json:"stream"`
		}
		_ = json.Unmarshal(body, &probe)
		if probe.Stream {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, stream)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(message)
	}
}

// benchEvents is the event stream of a message whose one content block is a
// propose_fix call with the JSON input raw, sent in pieces of 64 bytes.
func benchEvents(b *testing.B, raw string) string {
	var sb strings.Builder
	event := func(name string, data any) {
		d, err := json.Marshal(data)
		if err != nil {
			b.Fatal(err)
		}
		fmt.Fprintf(&sb, "event: %s\ndata: %s\n\n", name, d)
	}
	event("message_start", map[string]any{"type": "message_start", "message": map[string]any{
		"id": "msg_bench", "type": "message", "role": "assistant", "model": "claude-opus-5-5", "content": []any{},
		"stop_reason": nil, "usage": map[string]int{"input_tokens": 1000, "output_tokens": 1},
	}})
	event("content_block_start", map[string]any{"type": "content_block_start", "index": 0,
		"content_block": map[string]any{"type": "tool_use", "id": "toolu_1", "name": "propose_fix", "input": map[string]any{}}})
	for i := 0; i < len(raw); i += 64 {
		end := min(i+64, len(raw))
		event("content_block_delta", map[string]any{"type": "content_block_delta", "index": 0,
			"delta": map[string]any{"type": "input_json_delta", "partial_json": raw[i:end]}})
	}
	event("content_block_stop", map[string]any{"type": "content_block_stop", "index": 0})
	event("message_delta", map[string]any{"type": "message_delta",
		"delta": map[string]any{"stop_reason": "tool_use", "stop_details": nil}, "usage": map[string]int{"output_tokens": 500}})
	event("message_stop", map[string]any{"type": "message_stop"})
	return sb.String()
}
