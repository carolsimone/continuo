// Package llm provides LLM provider adapters for the agent-remediation.
// Each adapter makes one request to its API for a fix through the request's
// tool and returns the parsed answer as a ProposeResult.
package llm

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
	"time"

	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// compile-time assertion that anthropicProvider implements ports.LLMProvider.
var _ ports.LLMProvider = (*anthropicProvider)(nil)

const (
	anthropicVersion = "2023-06-01"
	// maxErrorBodyBytes is the maximum number of bytes read from a non-2xx response body
	// when constructing the error message.
	maxErrorBodyBytes = 512
	// anthropicMaxTokens is the token limit of an answer, the model's thinking
	// included.
	anthropicMaxTokens = 64000
	// anthropicEffort is the effort level every request asks for.
	anthropicEffort = "high"
	// anthropicIdleLimit is how long a request waits for the next data of its
	// answer, from the request to its headers and then between two reads of
	// the stream, before it is stopped.
	anthropicIdleLimit = 60 * time.Second
	// maxEventBytes is the longest line of the event stream the adapter reads.
	maxEventBytes = 8 << 20
)

// errIdle is the cause of the request's context once the answer sent no data
// for the idle limit.
var errIdle = errors.New("idle")

// anthropicProvider sends one streamed request to the Anthropic Messages API
// and joins the answer's events in memory. No limit bounds the whole request:
// it is stopped when no data comes for idle, and the caller's context (a
// step's limit) bounds it otherwise.
type anthropicProvider struct {
	baseURL string
	apiKey  string
	model   string
	client  *http.Client
	idle    time.Duration
}

// newAnthropic creates an anthropicProvider with the given base URL, API key, model, and HTTP client.
func newAnthropic(baseURL, apiKey, model string, client *http.Client) *anthropicProvider {
	return &anthropicProvider{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		model:   model,
		client:  client,
		idle:    anthropicIdleLimit,
	}
}

// anthropicRequest is the JSON body sent to POST /v1/messages.
type anthropicRequest struct {
	Model        string                `json:"model"`
	MaxTokens    int                   `json:"max_tokens"`
	Stream       bool                  `json:"stream"`
	System       string                `json:"system,omitempty"`
	Messages     []anthropicMessage    `json:"messages"`
	Tools        []anthropicTool       `json:"tools"`
	ToolChoice   anthropicToolChoice   `json:"tool_choice"`
	Thinking     anthropicThinking     `json:"thinking"`
	OutputConfig anthropicOutputConfig `json:"output_config"`
}

// anthropicMessage is a single message in the conversation history.
type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// anthropicTool is a tool definition in the Anthropic API format. A strict
// tool's input always matches its schema.
type anthropicTool struct {
	Name        string       `json:"name"`
	Description string       `json:"description"`
	Strict      bool         `json:"strict"`
	InputSchema objectSchema `json:"input_schema"`
}

// anthropicToolChoice lets the model choose whether to call a tool. The
// prompts tell it to always answer through the request's tool.
type anthropicToolChoice struct {
	Type string `json:"type"`
}

// anthropicThinking is the request's thinking setting. Display summarized
// streams a summary of the thinking while the model thinks, so a long think
// keeps sending data within the idle limit; the adapter reads past it.
type anthropicThinking struct {
	Type    string `json:"type"`
	Display string `json:"display"`
}

// anthropicOutputConfig is the request's effort level.
type anthropicOutputConfig struct {
	Effort string `json:"effort"`
}

// anthropicUsage is the answer's token accounting.
type anthropicUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
}

// anthropicEvent is one event of the answer's stream: the fields of every
// event type the adapter reads, each set only on its own type. The nested
// objects are values, not pointers, so decoding an event allocates only its
// strings; a null stop_details or category decodes as empty. Usage is a
// pointer, since only a message_delta that carries it changes the tokens.
type anthropicEvent struct {
	Type    string `json:"type"`
	Message struct {
		Model string         `json:"model"`
		Usage anthropicUsage `json:"usage"`
	} `json:"message"`
	Index        int `json:"index"`
	ContentBlock struct {
		Type string `json:"type"`
		Name string `json:"name"`
	} `json:"content_block"`
	Delta struct {
		Type        string `json:"type"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
		StopDetails struct {
			Category string `json:"category"`
		} `json:"stop_details"`
	} `json:"delta"`
	Usage *anthropicUsage `json:"usage"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// anthropicToolInput holds the structured fields returned by a fix tool.
// Which of them a given answer fills depends on the request's tool;
// UpdatedFiles carries a multi-file answer, the other fields a single-file one.
type anthropicToolInput struct {
	ProposedSQL            string                 `json:"proposed_sql"`
	ProposedContent        string                 `json:"proposed_content"`
	TargetFile             string                 `json:"target_file"`
	UpdatedFiles           []anthropicUpdatedFile `json:"updated_files"`
	Rationale              string                 `json:"rationale"`
	Confidence             string                 `json:"confidence"`
	SuspectedRootCauseNode string                 `json:"suspected_root_cause_node"`
}

// anthropicUpdatedFile is one entry of a multi-file answer's updated_files array.
type anthropicUpdatedFile struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// anthropicAnswer is an answer joined from its events.
type anthropicAnswer struct {
	model      string
	usage      anthropicUsage
	stopReason string
	category   string
	toolCalled bool
	toolInput  []byte
}

// Propose sends one streamed request to the Anthropic Messages API and reads
// how its answer ended: a call of the request's tool is the fix, a refusal is
// a Model refusal result with no part of the answer kept, and an answer with
// no complete call of the tool is an AnswerError. A stream that ends before
// message_stop, an error event and a stream that sends no data for the idle
// limit fail the call, and nothing of the answer is kept.
func (p *anthropicProvider) Propose(ctx context.Context, req ports.ProposeRequest) (ports.ProposeResult, error) {
	body, err := p.buildRequest(req)
	if err != nil {
		return ports.ProposeResult{}, fmt.Errorf("anthropic: build request: %w", err)
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	idle := time.AfterFunc(p.idle, func() { cancel(errIdle) })
	defer idle.Stop()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, p.baseURL+"/v1/messages", bytes.NewReader(body))
	if err != nil {
		return ports.ProposeResult{}, fmt.Errorf("anthropic: create http request: %w", err)
	}
	httpReq.Header.Set("content-type", "application/json")
	httpReq.Header.Set("x-api-key", p.apiKey)
	httpReq.Header.Set("anthropic-version", anthropicVersion)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		return ports.ProposeResult{}, p.failure(ctx, "http", err)
	}
	defer func() { _ = resp.Body.Close() }()
	idle.Reset(p.idle)

	if resp.StatusCode != http.StatusOK {
		limitedBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return ports.ProposeResult{}, fmt.Errorf("anthropic: %d: %s", resp.StatusCode, strings.TrimSpace(string(limitedBody)))
	}

	answer, err := readAnswer(&idleReader{r: resp.Body, timer: idle, d: p.idle}, req.ToolName)
	if err != nil {
		return ports.ProposeResult{}, p.failure(ctx, "read the answer", err)
	}
	return p.result(answer, req.ToolName)
}

// failure is the error of a call that failed at step: the idle limit when
// it stopped the call, err otherwise.
func (p *anthropicProvider) failure(ctx context.Context, step string, err error) error {
	if errors.Is(context.Cause(ctx), errIdle) {
		return fmt.Errorf("anthropic: %s: no data for %s", step, p.idle)
	}
	return fmt.Errorf("anthropic: %s: %w", step, err)
}

// buildRequest marshals the ProposeRequest into the Anthropic wire format.
func (p *anthropicProvider) buildRequest(req ports.ProposeRequest) ([]byte, error) {
	wireReq := anthropicRequest{
		Model:     p.model,
		MaxTokens: anthropicMaxTokens,
		Stream:    true,
		System:    req.System,
		Messages: []anthropicMessage{
			{Role: "user", Content: req.User},
		},
		Tools: []anthropicTool{
			{
				Name:        req.ToolName,
				Description: req.ToolDescription,
				Strict:      true,
				InputSchema: closedSchema(buildToolSchema(req.ToolParams)),
			},
		},
		ToolChoice:   anthropicToolChoice{Type: "auto"},
		Thinking:     anthropicThinking{Type: "adaptive", Display: "summarized"},
		OutputConfig: anthropicOutputConfig{Effort: anthropicEffort},
	}

	return json.Marshal(wireReq)
}

// readAnswer reads the event stream r to its message_stop and joins the
// answer: its model, tokens and how it ended, and the input of its call of
// the tool toolName, from the pieces of that block.
func readAnswer(r io.Reader, toolName string) (anthropicAnswer, error) {
	var a anthropicAnswer
	toolIndex := -1
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), maxEventBytes)
	var ev anthropicEvent
	for sc.Scan() {
		data, ok := bytes.CutPrefix(sc.Bytes(), []byte("data:"))
		if !ok {
			continue
		}
		ev = anthropicEvent{}
		if err := json.Unmarshal(data, &ev); err != nil {
			return a, fmt.Errorf("decode event: %w", err)
		}
		switch ev.Type {
		case "message_start":
			a.model, a.usage = ev.Message.Model, ev.Message.Usage
		case "content_block_start":
			if ev.ContentBlock.Type == "tool_use" && ev.ContentBlock.Name == toolName && toolIndex < 0 {
				toolIndex, a.toolCalled = ev.Index, true
			}
		case "content_block_delta":
			if ev.Index == toolIndex && ev.Delta.Type == "input_json_delta" {
				a.toolInput = append(a.toolInput, ev.Delta.PartialJSON...)
			}
		case "message_delta":
			a.stopReason, a.category = ev.Delta.StopReason, ev.Delta.StopDetails.Category
			if ev.Usage != nil {
				a.usage.OutputTokens = ev.Usage.OutputTokens
				if ev.Usage.InputTokens > 0 {
					a.usage.InputTokens = ev.Usage.InputTokens
				}
			}
		case "message_stop":
			return a, nil
		case "error":
			if ev.Error.Type == "" {
				return a, errors.New("error event")
			}
			return a, fmt.Errorf("error event: %s: %s", ev.Error.Type, ev.Error.Message)
		}
	}
	if err := sc.Err(); err != nil {
		return a, err
	}
	return a, errors.New("the stream ended before message_stop")
}

// result is the answer as the port gives it: a Model refusal, the fix of a
// call of toolName in an answer that ended with tool_use, or an AnswerError
// for an answer with neither, labelled max_tokens when it was cut off at the
// token limit and end_turn otherwise.
func (p *anthropicProvider) result(a anthropicAnswer, toolName string) (ports.ProposeResult, error) {
	model := a.model
	if model == "" {
		model = p.model
	}
	usage := ports.TokenUsage{Input: a.usage.InputTokens, Output: a.usage.OutputTokens}
	switch {
	case a.stopReason == ports.StopRefusal:
		category := a.category
		if category == "" {
			category = ports.RefusalNone
		}
		return ports.ProposeResult{Model: model, Usage: usage, StopReason: ports.StopRefusal, RefusalCategory: category}, nil
	case a.stopReason == ports.StopMaxTokens:
		return ports.ProposeResult{}, fmt.Errorf("anthropic: %w", &ports.AnswerError{
			StopReason: ports.StopMaxTokens, Model: model, Usage: usage,
			Detail: fmt.Sprintf("the answer reached the limit of %d tokens before its %s call was complete", anthropicMaxTokens, toolName),
		})
	case !a.toolCalled:
		return ports.ProposeResult{}, fmt.Errorf("anthropic: %w", &ports.AnswerError{
			StopReason: ports.StopEndTurn, Model: model, Usage: usage,
			Detail: fmt.Sprintf("the answer ended with %s without calling %s", a.stopReason, toolName),
		})
	case a.stopReason != ports.StopToolUse:
		return ports.ProposeResult{}, fmt.Errorf("anthropic: %w", &ports.AnswerError{
			StopReason: ports.StopEndTurn, Model: model, Usage: usage,
			Detail: fmt.Sprintf("the answer ended with %s before its %s call was complete", a.stopReason, toolName),
		})
	}
	var in anthropicToolInput
	if err := json.Unmarshal(a.toolInput, &in); err != nil {
		return ports.ProposeResult{}, fmt.Errorf("anthropic: decode the %s input: %w", toolName, err)
	}
	return ports.ProposeResult{
		ProposedSQL:            in.ProposedSQL,
		ProposedContent:        in.ProposedContent,
		TargetFile:             in.TargetFile,
		Files:                  anthropicFiles(in.UpdatedFiles),
		Rationale:              in.Rationale,
		Confidence:             in.Confidence,
		SuspectedRootCauseNode: in.SuspectedRootCauseNode,
		Model:                  model,
		Usage:                  usage,
		StopReason:             ports.StopToolUse,
		RefusalCategory:        ports.RefusalNone,
	}, nil
}

// idleReader reads r and moves the idle limit's timer on after every read
// that returns data.
type idleReader struct {
	r     io.Reader
	timer *time.Timer
	d     time.Duration
}

func (i *idleReader) Read(b []byte) (int, error) {
	n, err := i.r.Read(b)
	if n > 0 {
		i.timer.Reset(i.d)
	}
	return n, err
}

// anthropicFiles converts the wire form of a multi-file answer to the
// provider-agnostic one.
func anthropicFiles(in []anthropicUpdatedFile) []ports.ProposedFile {
	if len(in) == 0 {
		return nil
	}
	out := make([]ports.ProposedFile, 0, len(in))
	for _, f := range in {
		out = append(out, ports.ProposedFile{Path: f.Path, Content: f.Content})
	}
	return out
}
