package anthropic

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
)

// compile-time interface assertion.
var _ ports.LLMProvider = (*Provider)(nil)

const (
	anthropicVersion = "2023-06-01"
	// thinkingBindingBeta is the beta that lets a request set
	// thinking.block_binding.
	thinkingBindingBeta = "thinking-binding-controls-2026-08-01"
	// chatEffort is the effort level every request asks for.
	chatEffort    = "medium"
	sseDataPrefix = "data: "
	// scannerBufSize is the maximum SSE line size (1 MB handles large tool inputs).
	scannerBufSize = 1 << 20
)

// Provider sends requests to the Anthropic Messages API and parses the SSE stream.
// It uses only net/http — no vendor SDK.
type Provider struct {
	baseURL string
	apiKey  string
	model   string
	client  *http.Client
}

// NewProvider creates a Provider. client may be nil, in which case http.DefaultClient is used.
func NewProvider(baseURL, apiKey, model string, client *http.Client) *Provider {
	if client == nil {
		client = http.DefaultClient
	}
	return &Provider{baseURL: strings.TrimRight(baseURL, "/"), apiKey: apiKey, model: model, client: client}
}

// requestBody is the JSON body sent to POST /v1/messages.
type requestBody struct {
	Model        string            `json:"model"`
	MaxTokens    int               `json:"max_tokens"`
	Stream       bool              `json:"stream"`
	System       []wireSystemBlock `json:"system,omitempty"`
	Messages     []wireMessage     `json:"messages"`
	Tools        []wireTool        `json:"tools,omitempty"`
	Thinking     wireThinking      `json:"thinking"`
	OutputConfig wireOutputConfig  `json:"output_config"`
}

// wireThinking is the request's thinking setting: adaptive thinking, whose
// blocks the API drops from a request, instead of rejecting the request, when
// the history before a block changed since the block was written. A thread
// whose oldest turns the window leaves out, or whose refused turns are left
// out, changes that history.
type wireThinking struct {
	Type         string           `json:"type"`
	BlockBinding wireBlockBinding `json:"block_binding"`
}

// wireBlockBinding says what the API does with a thinking block whose earlier
// history changed.
type wireBlockBinding struct {
	PrefixMismatchBehavior string `json:"prefix_mismatch_behavior"`
}

// wireOutputConfig is the request's effort level.
type wireOutputConfig struct {
	Effort string `json:"effort"`
}

// StreamTurn sends the request to Anthropic, streams the SSE response, calls
// onDelta for each text fragment, and returns the complete TurnResult when the
// stream reaches message_stop. A Model refusal and a cut-off answer are
// results; an error event and a stream that ends before message_stop are
// errors.
func (p *Provider) StreamTurn(ctx context.Context, req ports.TurnRequest, onDelta func(text string)) (*ports.TurnResult, error) {
	wireMsgs, err := toWireMessages(req.Messages)
	if err != nil {
		return nil, fmt.Errorf("anthropic: mapping messages: %w", err)
	}
	markConversationBreakpoint(wireMsgs)

	body := requestBody{
		Model:        p.model,
		MaxTokens:    req.MaxTokens,
		Stream:       true,
		System:       toWireSystem(req.System),
		Messages:     wireMsgs,
		Tools:        toWireTools(req.Tools),
		Thinking:     wireThinking{Type: "adaptive", BlockBinding: wireBlockBinding{PrefixMismatchBehavior: "drop_block"}},
		OutputConfig: wireOutputConfig{Effort: chatEffort},
	}

	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("anthropic: marshal request: %w", err)
	}

	//nolint:gosec // G704: p.baseURL is the operator-configured LLM_BASE_URL or the public
	// Anthropic address; requests go only to its /v1/messages path, never to model or user input.
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/v1/messages", bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("anthropic: build request: %w", err)
	}
	httpReq.Header.Set("content-type", "application/json")
	httpReq.Header.Set("x-api-key", p.apiKey)
	httpReq.Header.Set("anthropic-version", anthropicVersion)
	httpReq.Header.Set("anthropic-beta", thinkingBindingBeta)

	resp, err := p.client.Do(httpReq) //nolint:gosec // G704: see NewRequestWithContext above; same trusted URL.
	if err != nil {
		return nil, fmt.Errorf("anthropic: http: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("anthropic: %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	return p.parseStream(resp.Body, onDelta)
}

// sseEvent is one parsed event from the stream: the fields of every event
// type the adapter reads, each set only on its own type.
type sseEvent struct {
	Type string `json:"type"`
	// message_start fields
	Message *struct {
		Model string      `json:"model"`
		Usage *tokenUsage `json:"usage"`
	} `json:"message,omitempty"`
	// content_block_start fields
	Index        int           `json:"index"`
	ContentBlock *contentBlock `json:"content_block,omitempty"`
	// content_block_delta and message_delta fields
	Delta *delta `json:"delta,omitempty"`
	// message_delta fields
	Usage *tokenUsage `json:"usage,omitempty"`
	// error fields
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

type tokenUsage struct {
	InputTokens              int `json:"input_tokens"`
	OutputTokens             int `json:"output_tokens"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens"`
}

type contentBlock struct {
	Type     string `json:"type"`
	ID       string `json:"id"`
	Name     string `json:"name"`
	Text     string `json:"text"`
	Thinking string `json:"thinking"`
}

type delta struct {
	Type        string `json:"type"`
	Text        string `json:"text"`
	Thinking    string `json:"thinking"`
	Signature   string `json:"signature"`
	PartialJSON string `json:"partial_json"`
	StopReason  string `json:"stop_reason"`
	StopDetails *struct {
		Category string `json:"category"`
	} `json:"stop_details"`
}

// blockState is one content block of the answer as its events arrive.
type blockState struct {
	kind      string // text, thinking or tool_use; any other kind is skipped
	text      strings.Builder
	signature strings.Builder
	id        string
	name      string
	input     strings.Builder
}

// content is the block as the port gives it. A tool call whose input does not
// parse is an error.
func (b *blockState) content() (domain.Content, error) {
	switch b.kind {
	case "text":
		return domain.TextContent{Text: b.text.String()}, nil
	case "thinking":
		return domain.ThinkingContent{Thinking: b.text.String(), Signature: b.signature.String()}, nil
	default:
		args, err := parseToolArgs(b.input.String())
		if err != nil {
			return nil, fmt.Errorf("parse tool args for %s: %w", b.name, err)
		}
		return domain.ToolCallContent{CallID: b.id, Tool: b.name, Args: args}, nil
	}
}

// parseStream reads SSE events from r up to message_stop and builds the
// TurnResult. Text, thinking and tool_use blocks are kept in the order they
// start; a block of any other kind is skipped.
func (p *Provider) parseStream(r io.Reader, onDelta func(text string)) (*ports.TurnResult, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, scannerBufSize), scannerBufSize)

	var (
		result   = ports.TurnResult{Model: p.model}
		blocks   []*blockState
		byIndex  = make(map[int]*blockState)
		category string
		stopped  bool
	)

	for !stopped && scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, sseDataPrefix) {
			continue
		}
		raw := strings.TrimPrefix(line, sseDataPrefix)

		var ev sseEvent
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			// Skip unparseable lines rather than failing; the stream may contain
			// comment or keep-alive lines beyond the data prefix.
			continue
		}

		switch ev.Type {
		case "message_start":
			if ev.Message != nil {
				if ev.Message.Model != "" {
					result.Model = ev.Message.Model
				}
				if ev.Message.Usage != nil {
					result.Usage.InputTokens = ev.Message.Usage.InputTokens
					result.Usage.CacheReadInputTokens = ev.Message.Usage.CacheReadInputTokens
					result.Usage.CacheCreationInputTokens = ev.Message.Usage.CacheCreationInputTokens
					// output_tokens in message_start is typically 1 (prefill); the
					// authoritative count comes from message_delta.
				}
			}

		case "content_block_start":
			if ev.ContentBlock == nil {
				continue
			}
			b := &blockState{kind: ev.ContentBlock.Type, id: ev.ContentBlock.ID, name: ev.ContentBlock.Name}
			switch b.kind {
			case "text":
				b.text.WriteString(ev.ContentBlock.Text)
				if ev.ContentBlock.Text != "" {
					onDelta(ev.ContentBlock.Text)
				}
			case "thinking":
				b.text.WriteString(ev.ContentBlock.Thinking)
			case "tool_use":
			default:
				continue
			}
			blocks = append(blocks, b)
			byIndex[ev.Index] = b

		case "content_block_delta":
			b, ok := byIndex[ev.Index]
			if !ok || ev.Delta == nil {
				continue
			}
			switch ev.Delta.Type {
			case "text_delta":
				b.text.WriteString(ev.Delta.Text)
				onDelta(ev.Delta.Text)
			case "thinking_delta":
				b.text.WriteString(ev.Delta.Thinking)
			case "signature_delta":
				b.signature.WriteString(ev.Delta.Signature)
			case "input_json_delta":
				b.input.WriteString(ev.Delta.PartialJSON)
			}

		case "message_delta":
			if ev.Delta != nil {
				result.StopReason = stopReason(ev.Delta.StopReason)
				if ev.Delta.StopDetails != nil {
					category = ev.Delta.StopDetails.Category
				}
			}
			if ev.Usage != nil {
				result.Usage.OutputTokens = ev.Usage.OutputTokens
			}

		case "message_stop":
			stopped = true

		case "error":
			if ev.Error == nil {
				return nil, errors.New("anthropic: error event")
			}
			return nil, fmt.Errorf("anthropic: error event: %s: %s", ev.Error.Type, ev.Error.Message)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("anthropic: reading stream: %w", err)
	}
	if !stopped {
		return nil, errors.New("anthropic: the stream ended before message_stop")
	}

	switch result.StopReason {
	case ports.StopRefusal:
		// A Model refusal withdraws the whole answer: none of its blocks is kept.
		result.RefusalCategory = category
		if result.RefusalCategory == "" {
			result.RefusalCategory = ports.RefusalNone
		}
		return &result, nil
	case ports.StopMaxTokens:
		result.RefusalCategory = ports.RefusalNone
		for _, b := range blocks {
			c, err := b.content()
			if err != nil {
				// The tool call the token limit cut off: it cannot run.
				continue
			}
			if th, ok := c.(domain.ThinkingContent); ok && th.Signature == "" {
				// The thinking block the token limit cut off before its
				// signature: the API cannot read it back.
				continue
			}
			result.Blocks = append(result.Blocks, c)
		}
		return &result, nil
	}
	result.RefusalCategory = ports.RefusalNone
	for _, b := range blocks {
		c, err := b.content()
		if err != nil {
			return nil, fmt.Errorf("anthropic: %w", err)
		}
		result.Blocks = append(result.Blocks, c)
	}
	return &result, nil
}

// stopReason maps the API's stop_reason to the port's: tool_use, max_tokens
// and refusal as they are, every other ending as end_turn.
func stopReason(s string) ports.StopReason {
	switch r := ports.StopReason(s); r {
	case ports.StopToolUse, ports.StopMaxTokens, ports.StopRefusal:
		return r
	default:
		return ports.StopEndTurn
	}
}

// parseToolArgs unmarshals accumulated partial JSON into map[string]string.
// An empty or blank string results in an empty map rather than an error.
func parseToolArgs(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return map[string]string{}, nil
	}
	var generic map[string]any
	if err := json.Unmarshal([]byte(raw), &generic); err != nil {
		return nil, err
	}
	result := make(map[string]string, len(generic))
	for k, v := range generic {
		switch sv := v.(type) {
		case string:
			result[k] = sv
		default:
			b, _ := json.Marshal(v)
			result[k] = string(b)
		}
	}
	return result, nil
}
