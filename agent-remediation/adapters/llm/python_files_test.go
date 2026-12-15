package llm_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/agent-remediation/adapters/llm"
	"github.com/carolsimone/continuo/agent-remediation/domain/prompt"
	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// pythonFixProposeRequest is the multi-file request shape the python contract
// prompt sends: a differently-named forced tool whose single interesting
// parameter is an array of {path, content} objects.
func pythonFixProposeRequest() prompt.ProposeRequest {
	return prompt.ProposeRequest{
		System:          "Fix the contract.",
		User:            "The node failed validation.",
		ToolName:        "propose_python_fix",
		ToolDescription: "Return the complete new content of every contract file that must change.",
		ToolParams: []prompt.ToolParam{
			{
				Name: "updated_files", Type: "array", Description: "Every file you changed.", Required: true,
				Items: []prompt.ToolParam{
					{Name: "path", Type: "string", Description: "The file's repository path."},
					{Name: "content", Type: "string", Description: "The complete new content."},
				},
			},
			{Name: "rationale", Type: "string", Description: "Explanation.", Required: true},
			{Name: "confidence", Type: "string", Description: "low, medium, or high.", Required: true},
		},
	}
}

// anthropicPythonFixInput is the input of a recorded propose_python_fix call
// that returns two complete files.
const anthropicPythonFixInput = `{"updated_files": [` +
	`{"path": "contracts/a.yml", "content": "nodes:\n  - schema: analytics\n"},` +
	`{"path": "contracts/b.yml", "content": "nodes: []\n"}],` +
	` "rationale": "Declared the column the script produces.", "confidence": "high"}`

// TestAnthropic_ParsesUpdatedFiles verifies that the Anthropic adapter reads a
// multi-file answer back off the wire. Without it the python contract prompt
// receives an empty file list and records every try as failed, no matter
// what the model actually proposed.
func TestAnthropic_ParsesUpdatedFiles(t *testing.T) {
	s := newStreamServer(t, toolCallStream("propose_python_fix", anthropicPythonFixInput))
	provider, err := llm.NewProvider("anthropic", "k", "claude-test", s.URL, s.Client())
	require.NoError(t, err)

	res, err := provider.Propose(context.Background(), pythonFixProposeRequest())
	require.NoError(t, err)
	require.Len(t, res.Files, 2)
	require.Equal(t, "contracts/a.yml", res.Files[0].Path)
	require.Equal(t, "nodes:\n  - schema: analytics\n", res.Files[0].Content)
	require.Equal(t, "contracts/b.yml", res.Files[1].Path)
	require.Equal(t, "Declared the column the script produces.", res.Rationale)
}

// TestAnthropic_BuildRequestRendersArrayItems verifies that an array parameter
// reaches the model with an "items" subschema naming its object properties. A
// bare {"type":"array"} tells the model nothing about what an element is, so
// the file list it returns would be unparseable by shape rather than by
// accident.
func TestAnthropic_BuildRequestRendersArrayItems(t *testing.T) {
	s := newStreamServer(t, toolCallStream("propose_python_fix", anthropicPythonFixInput))
	provider, err := llm.NewProvider("anthropic", "k", "claude-test", s.URL, s.Client())
	require.NoError(t, err)
	_, err = provider.Propose(context.Background(), pythonFixProposeRequest())
	require.NoError(t, err)

	var body map[string]any
	require.NoError(t, json.Unmarshal(s.body, &body))
	tools := body["tools"].([]any)
	schema := tools[0].(map[string]any)["input_schema"].(map[string]any)
	props := schema["properties"].(map[string]any)
	files := props["updated_files"].(map[string]any)
	require.Equal(t, "array", files["type"])

	items := files["items"].(map[string]any)
	require.Equal(t, "object", items["type"])
	itemProps := items["properties"].(map[string]any)
	require.Contains(t, itemProps, "path")
	require.Contains(t, itemProps, "content")
	require.ElementsMatch(t, []any{"path", "content"}, items["required"])
}

// TestAnthropic_RejectsAnswerNamingADifferentTool verifies that the adapter
// matches the tool_use block against the tool THIS request offered, rather
// than taking whatever tool_use block comes first. A block for another tool
// carries another schema, so accepting it would silently hand the caller a
// result whose fields belong to a different answer — an empty file list for a
// multi-file fix, which the caller can only read as "the model proposed
// nothing". The answer counts as one that ended without calling the tool.
func TestAnthropic_RejectsAnswerNamingADifferentTool(t *testing.T) {
	s := newStreamServer(t, toolCallStream("propose_fix",
		`{"proposed_sql": "SELECT 1", "rationale": "not the answer that was asked for", "confidence": "high"}`))
	provider, err := llm.NewProvider("anthropic", "k", "claude-test", s.URL, s.Client())
	require.NoError(t, err)

	_, err = provider.Propose(context.Background(), pythonFixProposeRequest())
	var ae *ports.AnswerError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, ports.StopEndTurn, ae.StopReason)
	require.Contains(t, err.Error(), "propose_python_fix",
		"the error must name the tool that was offered and not called")
}

// openaiPythonFixResponse is a recorded chat-completions response whose
// propose_python_fix arguments carry the multi-file answer.
const openaiPythonFixResponse = `{
  "choices": [
    {
      "message": {
        "tool_calls": [
          {
            "function": {
              "name": "propose_python_fix",
              "arguments": "{\"updated_files\":[{\"path\":\"contracts/a.yml\",\"content\":\"nodes: []\\n\"}],\"rationale\":\"Fixed.\",\"confidence\":\"medium\"}"
            }
          }
        ]
      }
    }
  ]
}`

// TestOpenAI_ParsesUpdatedFiles verifies the same multi-file answer decodes on
// the OpenAI-compatible adapter, so the python contract prompt works on either provider.
func TestOpenAI_ParsesUpdatedFiles(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(openaiPythonFixResponse))
	}))
	defer srv.Close()

	provider, err := llm.NewProvider("openai-compatible", "k", "gpt-test", srv.URL, srv.Client())
	require.NoError(t, err)

	res, err := provider.Propose(context.Background(), pythonFixProposeRequest())
	require.NoError(t, err)
	require.Len(t, res.Files, 1)
	require.Equal(t, "contracts/a.yml", res.Files[0].Path)
	require.Equal(t, "nodes: []\n", res.Files[0].Content)
}

// TestOpenAI_BuildRequestRendersArrayItems verifies the OpenAI adapter renders
// the same "items" subschema as the Anthropic one.
func TestOpenAI_BuildRequestRendersArrayItems(t *testing.T) {
	var captured []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(openaiPythonFixResponse))
	}))
	defer srv.Close()

	provider, err := llm.NewProvider("openai-compatible", "k", "gpt-test", srv.URL, srv.Client())
	require.NoError(t, err)
	_, err = provider.Propose(context.Background(), pythonFixProposeRequest())
	require.NoError(t, err)

	var body map[string]any
	require.NoError(t, json.Unmarshal(captured, &body))
	tools := body["tools"].([]any)
	params := tools[0].(map[string]any)["function"].(map[string]any)["parameters"].(map[string]any)
	files := params["properties"].(map[string]any)["updated_files"].(map[string]any)
	items := files["items"].(map[string]any)
	require.Equal(t, "object", items["type"])
	require.Contains(t, items["properties"], "path")
	require.Contains(t, items["properties"], "content")
}
