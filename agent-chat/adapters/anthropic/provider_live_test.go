package anthropic

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
	"github.com/stretchr/testify/require"
)

// The live tests run the adapter against the real Anthropic API, with the
// model ANTHROPIC_MODEL (claude-haiku-5-5, the chart's default, when unset).
// They are skipped unless ANTHROPIC_API_KEY is set; the llm-live CI check runs
// them for every supported model. Run them with:
//
//	cd agent-chat && ANTHROPIC_API_KEY=... ANTHROPIC_MODEL=claude-opus-5-5 go test ./adapters/anthropic/ -run '^TestStreamTurn_Live_' -count 1 -v

// liveProvider returns the adapter for the live API, skipping the test when
// no key is set.
func liveProvider(t *testing.T) (*Provider, string) {
	t.Helper()
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Skip("ANTHROPIC_API_KEY not set; skipping the real Anthropic API")
	}
	model := os.Getenv("ANTHROPIC_MODEL")
	if model == "" {
		model = "claude-haiku-5-5"
	}
	return NewProvider("https://api.anthropic.com", key, model, &http.Client{}), model
}

var liveTools = []ports.ToolDef{
	{Name: "schedule_list", Description: "List every schedule with its last run's status. Takes no arguments."},
	{
		Name: "schedule_status", Description: "Show the latest run of one schedule, task by task.",
		Params: []ports.ToolParam{{Name: "name", Description: "The schedule's name.", Required: true}},
	},
}

const liveSystem = "You answer questions about the data pipelines of continuo. " +
	"Use the tools to read the schedules; never guess what they hold."

// liveTurn sends history and fails the test on an error.
func liveTurn(t *testing.T, p *Provider, history []domain.Message) *ports.TurnResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	res, err := p.StreamTurn(ctx, ports.TurnRequest{System: liveSystem, Messages: history, Tools: liveTools, MaxTokens: 16000}, func(string) {})
	require.NoError(t, err, "the API refused a history the adapter built")
	return res
}

// answerRows are the rows the session stores for an answer, then a result
// with output for each of its tool calls.
func answerRows(res *ports.TurnResult, output string) []domain.Message {
	var rows, results []domain.Message
	for _, b := range res.Blocks {
		switch c := b.(type) {
		case domain.ThinkingContent:
			rows = append(rows, domain.Message{Role: domain.RoleThinking, Content: c})
		case domain.TextContent:
			if c.Text != "" {
				rows = append(rows, domain.Message{Role: domain.RoleAssistant, Content: c})
			}
		case domain.ToolCallContent:
			rows = append(rows, domain.Message{Role: domain.RoleToolCall, Content: c})
			results = append(results, domain.Message{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: c.CallID, Output: output}})
		}
	}
	return append(rows, results...)
}

func countThinking(res *ports.TurnResult) int {
	n := 0
	for _, b := range res.Blocks {
		if _, ok := b.(domain.ThinkingContent); ok {
			n++
		}
	}
	return n
}

// thinkingToolAnswer sends history until the model answers with a thinking
// block and a tool call, at most three times, and fails the test otherwise.
func thinkingToolAnswer(t *testing.T, p *Provider, history []domain.Message) *ports.TurnResult {
	t.Helper()
	for range 3 {
		res := liveTurn(t, p, history)
		if res.StopReason == ports.StopToolUse && countThinking(res) > 0 {
			return res
		}
		t.Logf("the answer ended with %s and %d thinking blocks; asking again", res.StopReason, countThinking(res))
	}
	t.Fatal("the model answered three times without a thinking block and a tool call, so the round trip of a thinking block is untested")
	return nil
}

const liveQuestion = "Three schedules feed the revenue report: daily_orders, daily_refunds and fx_rates. " +
	"The report is wrong only on days after a refund larger than the order it refunds. " +
	"Work out which schedule is most likely at fault, then read that schedule's latest run with the tool."

const liveFailedRun = `{"status":"failed","failed_task":"refunds_join"}`

const liveSchedules = `{"schedules":["daily_orders","daily_refunds","fx_rates"]}`

// The history of a tool round trip carries the thinking blocks of the answer
// that called the tool, unchanged and in place, and the API accepts it.
func TestStreamTurn_Live_ToolRoundTripSendsThinkingBack(t *testing.T) {
	p, model := liveProvider(t)
	history := []domain.Message{{Role: domain.RoleUser, Content: domain.TextContent{Text: liveQuestion}}}

	first := thinkingToolAnswer(t, p, history)
	require.Contains(t, first.Model, model)
	history = append(history, answerRows(first, liveFailedRun)...)

	second := liveTurn(t, p, history)
	require.Contains(t, []ports.StopReason{ports.StopEndTurn, ports.StopToolUse}, second.StopReason)
	t.Logf("%s: %d thinking blocks sent back; the next answer ended with %s", model, countThinking(first), second.StopReason)
}

// A history whose oldest turn was removed, as the window removes it, while
// the later turn's thinking blocks stay, is accepted: the API drops the
// thinking blocks whose earlier history changed instead of refusing the
// request.
func TestStreamTurn_Live_CutHistoryIsAccepted(t *testing.T) {
	p, model := liveProvider(t)
	opening := []domain.Message{{Role: domain.RoleUser, Content: domain.TextContent{Text: "Which schedules are there? Read them with the tool."}}}
	listed := liveTurn(t, p, opening)
	opening = append(opening, answerRows(listed, liveSchedules)...)
	if listed.StopReason == ports.StopToolUse {
		closing := liveTurn(t, p, opening)
		opening = append(opening, answerRows(closing, liveSchedules)...)
	}

	question := domain.Message{Role: domain.RoleUser, Content: domain.TextContent{Text: liveQuestion}}
	later := thinkingToolAnswer(t, p, append(append([]domain.Message{}, opening...), question))
	cut := append([]domain.Message{question}, answerRows(later, liveFailedRun)...)

	res := liveTurn(t, p, cut)
	require.Contains(t, []ports.StopReason{ports.StopEndTurn, ports.StopToolUse}, res.StopReason)
	t.Logf("%s accepted a history without its oldest turn, with %d later thinking blocks", model, countThinking(later))
}

// A follow-up turn whose history holds a no-argument tool_use block and its
// result is accepted: the block's input is sent as an empty object.
func TestStreamTurn_Live_EmptyToolArgsRoundTrip(t *testing.T) {
	p, _ := liveProvider(t)
	res := liveTurn(t, p, []domain.Message{
		{Role: domain.RoleUser, Content: domain.TextContent{Text: "List the schedules."}},
		{Role: domain.RoleToolCall, Content: domain.ToolCallContent{CallID: "toolu_test_1", Tool: "schedule_list", Args: map[string]string{}}},
		{Role: domain.RoleToolResult, Content: domain.ToolResultContent{CallID: "toolu_test_1", Output: "No schedules found."}},
	})
	require.NotEmpty(t, res.Blocks, "an empty answer")
}
