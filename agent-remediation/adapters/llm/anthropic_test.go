package llm_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/agent-remediation/adapters/llm"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildTestProposeRequest() prompt.ProposeRequest {
	return prompt.ProposeRequest{
		System:          "You are a data engineering assistant.",
		User:            "Fix the failed model.",
		ToolName:        "propose_fix",
		ToolDescription: "Propose a corrected version of the failed dbt model's SQL.",
		ToolParams: []prompt.ToolParam{
			{Name: "proposed_sql", Type: "string", Description: "The complete corrected SQL.", Required: true},
			{Name: "rationale", Type: "string", Description: "Explanation of the fix.", Required: true},
			{Name: "confidence", Type: "string", Description: "low, medium, or high.", Required: true},
			{Name: "suspected_root_cause_node", Type: "string", Description: "Upstream node id or empty.", Required: false},
		},
	}
}

// recorded is the event stream recorded under testdata/anthropic/name.
func recorded(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "anthropic", name)) //nolint:gosec // G304: a fixed testdata file name
	require.NoError(t, err)
	return b
}

// streamServer answers every request with the event stream body, and keeps
// the last request's body and headers.
type streamServer struct {
	*httptest.Server
	body    []byte
	headers http.Header
	path    string
}

func newStreamServer(t *testing.T, stream []byte) *streamServer {
	t.Helper()
	s := &streamServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.body, _ = io.ReadAll(r.Body)
		s.headers, s.path = r.Header.Clone(), r.URL.Path
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write(stream)
	}))
	t.Cleanup(s.Close)
	return s
}

func proposeFrom(t *testing.T, s *streamServer) (ports.ProposeResult, error) {
	t.Helper()
	provider, err := llm.NewProvider("anthropic", "sk-test-key", "claude-opus-5-5", s.URL, s.Client())
	require.NoError(t, err)
	return provider.Propose(context.Background(), buildTestProposeRequest())
}

// The request offers the request's tool without forcing it, as a strict tool
// whose schema closes its fields, asks for adaptive thinking at effort high,
// streams the answer and allows 64,000 tokens.
func TestAnthropic_RequestOffersAStrictToolAndStreams(t *testing.T) {
	s := newStreamServer(t, recorded(t, "fix_after_thinking_and_text.sse"))
	_, err := proposeFrom(t, s)
	require.NoError(t, err)

	var body map[string]any
	require.NoError(t, json.Unmarshal(s.body, &body))
	assert.Equal(t, "claude-opus-5-5", body["model"])
	assert.Equal(t, float64(64000), body["max_tokens"])
	assert.Equal(t, true, body["stream"])
	assert.Equal(t, map[string]any{"type": "auto"}, body["tool_choice"])
	// The thinking summary streams while the model thinks, so a long think
	// keeps sending data within the idle limit.
	assert.Equal(t, map[string]any{"type": "adaptive", "display": "summarized"}, body["thinking"])
	assert.Equal(t, map[string]any{"effort": "high"}, body["output_config"])
	assert.Equal(t, "You are a data engineering assistant.", body["system"])
	assert.Equal(t, []any{map[string]any{"role": "user", "content": "Fix the failed model."}}, body["messages"])

	tools := body["tools"].([]any)
	require.Len(t, tools, 1)
	tool := tools[0].(map[string]any)
	assert.Equal(t, "propose_fix", tool["name"])
	assert.Equal(t, true, tool["strict"])
	schema := tool["input_schema"].(map[string]any)
	assert.Equal(t, "object", schema["type"])
	assert.Equal(t, false, schema["additionalProperties"])
	assert.ElementsMatch(t, []any{"proposed_sql", "rationale", "confidence"}, schema["required"])
	assert.Contains(t, schema["properties"], "suspected_root_cause_node")

	assert.Equal(t, "/v1/messages", s.path)
	assert.Equal(t, "sk-test-key", s.headers.Get("X-Api-Key"))
	assert.Equal(t, "2023-06-01", s.headers.Get("Anthropic-Version"))
	assert.Equal(t, "application/json", s.headers.Get("Content-Type"))
}

// A multi-file tool's array of objects is closed too, at every level, so a
// strict tool accepts it.
func TestAnthropic_ClosesEveryObjectOfTheSchema(t *testing.T) {
	s := newStreamServer(t, recorded(t, "fix_after_thinking_and_text.sse"))
	provider, err := llm.NewProvider("anthropic", "k", "claude-opus-5-5", s.URL, s.Client())
	require.NoError(t, err)
	req := buildTestProposeRequest()
	req.ToolParams = append(req.ToolParams, prompt.ToolParam{
		Name: "updated_files", Type: "array", Required: true,
		Items: []prompt.ToolParam{{Name: "path", Type: "string"}, {Name: "content", Type: "string"}},
	})
	_, err = provider.Propose(context.Background(), req)
	require.NoError(t, err)

	var body struct {
		Tools []struct {
			InputSchema struct {
				Properties map[string]struct {
					Items map[string]any `json:"items"`
				} `json:"properties"`
			} `json:"input_schema"`
		} `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(s.body, &body))
	items := body.Tools[0].InputSchema.Properties["updated_files"].Items
	assert.Equal(t, false, items["additionalProperties"])
	assert.ElementsMatch(t, []any{"path", "content"}, items["required"])
}

// A fix whose tool call follows a thinking block and a text block is read
// from the joined pieces of the tool's input, with the answer's model and
// tokens.
func TestAnthropic_ReadsTheFixFromTheStream(t *testing.T) {
	res, err := proposeFrom(t, newStreamServer(t, recorded(t, "fix_after_thinking_and_text.sse")))
	require.NoError(t, err)

	assert.Equal(t, "SELECT id, name FROM users WHERE active = true", res.ProposedSQL)
	assert.Equal(t, "Added missing WHERE clause to filter active users.", res.Rationale)
	assert.Equal(t, "high", res.Confidence)
	assert.Equal(t, "model.service_1.users", res.SuspectedRootCauseNode)
	assert.Equal(t, "claude-opus-5-5", res.Model)
	assert.Equal(t, ports.TokenUsage{Input: 1200, Output: 350}, res.Usage)
	assert.Equal(t, ports.StopToolUse, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.False(t, res.Refused())
	assert.False(t, res.Cached)
}

// A refusal before any output or in the middle of the stream is a Model
// refusal result, with the provider's category or none, and no part of a fix.
func TestAnthropic_ARefusalIsAResult(t *testing.T) {
	for _, tc := range []struct {
		file     string
		category string
		output   int
	}{
		{"refusal_before_output_cyber.sse", "cyber", 0},
		{"refusal_before_output_no_category.sse", ports.RefusalNone, 0},
		{"refusal_mid_stream_bio.sse", "bio", 12},
		{"refusal_mid_stream_no_details.sse", ports.RefusalNone, 12},
	} {
		t.Run(tc.file, func(t *testing.T) {
			res, err := proposeFrom(t, newStreamServer(t, recorded(t, tc.file)))
			require.NoError(t, err)
			assert.Equal(t, ports.ProposeResult{
				Model:           "claude-opus-5-5",
				Usage:           ports.TokenUsage{Input: 1200, Output: tc.output},
				StopReason:      ports.StopRefusal,
				RefusalCategory: tc.category,
			}, res)
			assert.True(t, res.Refused())
		})
	}
}

// An answer that does not call the tool, and one cut off at the token limit,
// fail with an AnswerError that says how the answer ended and what it used.
func TestAnthropic_AnAnswerWithNoFixIsAnAnswerError(t *testing.T) {
	for _, tc := range []struct {
		file   string
		stop   string
		output int
		detail string
	}{
		{"no_tool_call.sse", ports.StopEndTurn, 40, "the answer ended with end_turn without calling propose_fix"},
		{"cut_off.sse", ports.StopMaxTokens, 64000, "the answer reached the limit of 64000 tokens before its propose_fix call was complete"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			_, err := proposeFrom(t, newStreamServer(t, recorded(t, tc.file)))
			var ae *ports.AnswerError
			require.ErrorAs(t, err, &ae)
			assert.Equal(t, ports.AnswerError{
				StopReason: tc.stop, Model: "claude-opus-5-5",
				Usage: ports.TokenUsage{Input: 1200, Output: tc.output}, Detail: tc.detail,
			}, *ae)
		})
	}
}

// A complete call of the tool in an answer that did not end with tool_use is
// no fix: only an answer that ended with its tool call holds a whole one.
func TestAnthropic_AToolCallIsAFixOnlyWhenTheAnswerEndedWithIt(t *testing.T) {
	stream := strings.Replace(string(toolCallStream("propose_fix",
		`{"proposed_sql": "select 1", "rationale": "r", "confidence": "high"}`)), `"stop_reason":"tool_use"`, `"stop_reason":"pause_turn"`, 1)
	_, err := proposeFrom(t, newStreamServer(t, []byte(stream)))
	var ae *ports.AnswerError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, ports.StopEndTurn, ae.StopReason)
	assert.Equal(t, "the answer ended with pause_turn before its propose_fix call was complete", ae.Detail)
}

// A stream that breaks before message_stop is thrown away: the call fails,
// and is no AnswerError, since no answer ended.
func TestAnthropic_AStreamThatBreaksFails(t *testing.T) {
	_, err := proposeFrom(t, newStreamServer(t, recorded(t, "broken_before_message_stop.sse")))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the stream ended before message_stop")
	var ae *ports.AnswerError
	assert.False(t, errors.As(err, &ae))
}

// An error event in the stream fails the call with the provider's error.
func TestAnthropic_AnErrorEventFails(t *testing.T) {
	_, err := proposeFrom(t, newStreamServer(t, recorded(t, "overloaded.sse")))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "overloaded_error: Overloaded")
}

// An error event with no body fails the call and says it was an error event.
func TestAnErrorEventWithNoBodyFails(t *testing.T) {
	_, err := proposeFrom(t, newStreamServer(t, []byte("event: error\ndata: {\"type\": \"error\"}\n\n")))
	require.Error(t, err)
	assert.Equal(t, "anthropic: read the answer: error event", err.Error())
}

// A non-2xx answer fails with its status and body.
func TestAnthropic_NonOKStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"bad"}}`))
	}))
	defer srv.Close()
	provider, err := llm.NewProvider("anthropic", "k", "claude-opus-5-5", srv.URL, srv.Client())
	require.NoError(t, err)

	_, err = provider.Propose(context.Background(), buildTestProposeRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "400")
	assert.Contains(t, err.Error(), "invalid_request_error")
}

// A server that stops sending data for the idle limit is cut off, whether it
// goes quiet before its headers or in the middle of the stream, and a server
// that keeps sending is not, however long it takes in all.
func TestAnthropic_IdleLimit(t *testing.T) {
	const idle = 200 * time.Millisecond
	stream := recorded(t, "fix_after_thinking_and_text.sse")
	propose := func(t *testing.T, h http.HandlerFunc) error {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		_, err := llm.NewAnthropicWithIdleLimit(srv.URL, "k", "claude-opus-5-5", srv.Client(), idle).
			Propose(context.Background(), buildTestProposeRequest())
		return err
	}
	// hang sends nothing until the client gives up the request.
	hang := func(r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}

	t.Run("quiet before the headers", func(t *testing.T) {
		start := time.Now()
		err := propose(t, func(_ http.ResponseWriter, r *http.Request) { hang(r) })
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no data for 200ms")
		assert.Less(t, time.Since(start), 5*time.Second)
	})
	t.Run("quiet in the middle of the stream", func(t *testing.T) {
		err := propose(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write(stream[:len(stream)/2])
			w.(http.Flusher).Flush()
			hang(r)
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "no data for 200ms")
	})
	t.Run("slow but never quiet", func(t *testing.T) {
		err := propose(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			for i := 0; i < len(stream); i += len(stream) / 8 {
				_, _ = w.Write(stream[i:min(i+len(stream)/8, len(stream))])
				w.(http.Flusher).Flush()
				time.Sleep(idle / 2)
			}
		})
		require.NoError(t, err)
	})
}

// toolCallStream is the event stream of an answer whose one content block
// calls the tool name with the JSON input, sent in two pieces, and which ends
// with tool_use.
func toolCallStream(name, input string) []byte {
	half := len(input) / 2
	piece := func(s string) string {
		b, _ := json.Marshal(s)
		return string(b)
	}
	return []byte(`event: message_start
data: {"type":"message_start","message":{"id":"msg_t","type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_t","name":"` + name + `","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":` + piece(input[:half]) + `}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":` + piece(input[half:]) + `}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use","stop_sequence":null,"stop_details":null},"usage":{"output_tokens":20}}

event: message_stop
data: {"type":"message_stop"}

`)
}

// A single-file fix that names its file is read with its target file and its
// complete new content.
func TestAnthropic_ReadsTargetFileAndContent(t *testing.T) {
	res, err := proposeFrom(t, newStreamServer(t, toolCallStream("propose_fix",
		`{"target_file": "models/x.yml", "proposed_content": "version: 2\n", "rationale": "r", "confidence": "high"}`)))
	require.NoError(t, err)
	assert.Equal(t, "models/x.yml", res.TargetFile)
	assert.Equal(t, "version: 2\n", res.ProposedContent)
}
