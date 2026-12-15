package ports

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
)

// ProposeRequest is the provider-agnostic request built by domain/prompt.
type ProposeRequest = prompt.ProposeRequest

// ProposedFile is one complete file a multi-file fix returns: the repository
// path it changes and that file's full new content, never a diff.
type ProposedFile struct {
	Path    string
	Content string
}

// TokenUsage is the tokens one model call consumed, as the provider reports
// them: Input is the prompt side, Output the completion side.
type TokenUsage struct {
	Input  int
	Output int
}

// The stop reasons of a model answer: how the answer ended, as the
// provider reports it.
const (
	// StopToolUse: the answer called the request's tool, which holds the fix.
	StopToolUse = "tool_use"
	// StopEndTurn: the answer ended without calling the request's tool.
	StopEndTurn = "end_turn"
	// StopMaxTokens: the answer reached the request's token limit and was cut
	// off.
	StopMaxTokens = "max_tokens"
	// StopRefusal: the model provider declined to answer the request, for its
	// own safety reasons (a Model refusal).
	StopRefusal = "refusal"
)

// RefusalNone is the refusal category of an answer that names none: every
// answer that is not a Model refusal, and a refusal whose provider gave no
// category.
const RefusalNone = "none"

// ProposeResult is the structured fix-tool call result. Which fields carry the
// answer depends on the tool of the request: a single-file fix fills
// ProposedSQL or TargetFile+ProposedContent, while a multi-file fix (a python
// node's contract) fills Files. Usage is the provider-reported token count of
// the call, and Cached is true when the result was replayed from the response
// cache instead of a new model call (Usage is then the original call's).
// StopReason is how the answer ended: StopToolUse for a fix, or StopRefusal
// for a Model refusal, which carries no fix field and names the provider's
// RefusalCategory (RefusalNone when it gave none). A Model refusal is a
// result, not an error, so the response cache keeps it like any answer.
type ProposeResult struct {
	ProposedSQL            string
	ProposedContent        string // corrected content for the chosen TargetFile (compile/seed)
	TargetFile             string // repo-relative path the fix targets (compile/seed)
	Files                  []ProposedFile
	Rationale              string
	Confidence             string
	SuspectedRootCauseNode string
	Model                  string
	Usage                  TokenUsage
	Cached                 bool
	StopReason             string
	RefusalCategory        string
}

// Refused reports whether the result is a Model refusal.
func (r ProposeResult) Refused() bool {
	return r.StopReason == StopRefusal
}

// Ending is how the answer ended, its stop reason and its refusal category,
// with the defaults of a result that names none: an answer with no stop
// reason is a fix (StopToolUse), and one with no category names RefusalNone.
func (r ProposeResult) Ending() (stopReason, category string) {
	stopReason, category = r.StopReason, r.RefusalCategory
	if stopReason == "" {
		stopReason = StopToolUse
	}
	if category == "" {
		category = RefusalNone
	}
	return stopReason, category
}

// AnswerError is the error of a model call the model answered without a fix:
// the answer ended with StopReason, StopEndTurn when it did not call the
// request's tool or StopMaxTokens when it was cut off at the token limit. It
// carries the model and the tokens of the answer, so the call is counted though
// its step fails.
type AnswerError struct {
	StopReason string
	Model      string
	Usage      TokenUsage
	Detail     string
}

// Answer is the answer the error stands for, as the port gives an answer: its
// model, tokens and stop reason, and no field of a fix.
func (e *AnswerError) Answer() ProposeResult {
	return ProposeResult{Model: e.Model, Usage: e.Usage, StopReason: e.StopReason, RefusalCategory: RefusalNone}
}

func (e *AnswerError) Error() string {
	return fmt.Sprintf("the model's answer ended with %s: %s", e.StopReason, e.Detail)
}

// LLMProvider makes one single-shot request for a fix. Implementations
// translate ProposeRequest to their wire format, offer the request's tool, and
// parse the structured result: a fix, a Model refusal, or an AnswerError for an
// answer that holds neither.
type LLMProvider interface {
	Propose(ctx context.Context, req ProposeRequest) (ProposeResult, error)
}
