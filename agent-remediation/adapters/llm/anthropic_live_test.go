package llm_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/adapters/llm"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// TestAnthropic_LiveAnswerIsAFix runs the adapter against the real Anthropic
// API, with the model ANTHROPIC_MODEL (claude-haiku-5-5, the chart's default,
// when unset). The API accepts the request the adapter sends (a strict tool
// with an optional field and an array of objects, adaptive thinking, effort
// high, a stream), and the answer is a call of the tool whose fields the
// adapter reads into a fix. It is skipped unless ANTHROPIC_API_KEY is set; the
// llm-live CI check runs it for every supported model. ANTHROPIC_RECORD_DIR,
// when set, names a folder the answer's event stream is written to as
// <model>.sse, which testdata/anthropic can take as a recorded answer.
//
// Run it with:
//
//	cd agent-remediation && ANTHROPIC_API_KEY=... ANTHROPIC_MODEL=claude-opus-5-5 go test ./adapters/llm/ -run TestAnthropic_LiveAnswerIsAFix -count 1 -v
func TestAnthropic_LiveAnswerIsAFix(t *testing.T) {
	key := os.Getenv("ANTHROPIC_API_KEY")
	if key == "" {
		t.Skip("ANTHROPIC_API_KEY not set; skipping the real Anthropic API")
	}
	model := os.Getenv("ANTHROPIC_MODEL")
	if model == "" {
		model = "claude-haiku-5-5"
	}
	client := &http.Client{}
	var recorded bytes.Buffer
	if dir := os.Getenv("ANTHROPIC_RECORD_DIR"); dir != "" {
		client.Transport = teeTransport{into: &recorded}
		t.Cleanup(func() {
			require.NoError(t, os.WriteFile(filepath.Join(dir, model+".sse"), recorded.Bytes(), 0o600)) //nolint:gosec // G703: the folder and the model name are the test runner's own environment
		})
	}
	provider, err := llm.NewProvider("anthropic", key, model, "", client)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	res, err := provider.Propose(ctx, liveRequest())

	require.NoError(t, err)
	assert.Equal(t, ports.StopToolUse, res.StopReason)
	assert.Equal(t, ports.RefusalNone, res.RefusalCategory)
	assert.Contains(t, res.ProposedSQL, "customer_id")
	assert.NotEmpty(t, res.Rationale)
	assert.Contains(t, []string{"low", "medium", "high"}, res.Confidence)
	assert.Contains(t, res.Model, model)
	assert.Positive(t, res.Usage.Input)
	assert.Positive(t, res.Usage.Output)
	t.Logf("%s answered with %d input and %d output tokens: %s", res.Model, res.Usage.Input, res.Usage.Output, res.Rationale)
}

// liveRequest is a small fix request in the shape of the prompts: a model
// whose column was renamed upstream, and a tool with required fields, an
// optional field and an optional array of objects.
func liveRequest() prompt.ProposeRequest {
	return prompt.ProposeRequest{
		System: "You fix failed dbt models. Always answer by calling the propose_fix tool, " +
			"with the complete corrected SQL of the model.",
		User: "The dbt model models/orders.sql failed to compile:\n\n" +
			"    select id, cust_id from {{ ref('stg_orders') }}\n\n" +
			"Error: column \"cust_id\" does not exist. The upstream model stg_orders renamed cust_id to customer_id.",
		ToolName:        "propose_fix",
		ToolDescription: "Propose the complete corrected SQL of the failed model.",
		ToolParams: []prompt.ToolParam{
			{Name: "proposed_sql", Type: "string", Description: "The complete corrected SQL.", Required: true},
			{Name: "rationale", Type: "string", Description: "Why the fix works, in one sentence.", Required: true},
			{Name: "confidence", Type: "string", Description: "low, medium or high.", Required: true},
			{Name: "suspected_root_cause_node", Type: "string", Description: "The upstream node id that caused the failure, or empty."},
			{
				Name: "updated_files", Type: "array", Description: "Other files the fix changes; leave it out when there are none.",
				Items: []prompt.ToolParam{
					{Name: "path", Type: "string", Description: "The file's repository path."},
					{Name: "content", Type: "string", Description: "The file's complete new content."},
				},
			},
		},
	}
}

// teeTransport copies every response body it reads into into.
type teeTransport struct{ into *bytes.Buffer }

func (t teeTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.TeeReader(resp.Body, t.into), resp.Body}
	return resp, nil
}
