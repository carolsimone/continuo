package openai

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/agent-chat/domain"
	"github.com/carolsimone/continuo/agent-chat/service/ports"
)

// wireMessage is the OpenAI chat-completions API representation of a single conversation turn.
// An assistant message may carry both content (text) and tool_calls in the same object.
type wireMessage struct {
	Role       string         `json:"role"`
	Content    string         `json:"content,omitempty"`
	ToolCalls  []wireToolCall `json:"tool_calls,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
}

// wireToolCall is one tool invocation inside an assistant message.
type wireToolCall struct {
	ID       string           `json:"id"`
	Type     string           `json:"type"`
	Function wireToolFunction `json:"function"`
}

// wireToolFunction holds the name and JSON-encoded arguments of a tool call.
type wireToolFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// wireTool is the OpenAI API representation of an available tool.
type wireTool struct {
	Type     string          `json:"type"`
	Function wireToolDetails `json:"function"`
}

// wireToolDetails holds the function metadata and parameter schema.
type wireToolDetails struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  wireToolParams `json:"parameters"`
}

// wireToolParams is the JSON Schema object describing a tool's parameters.
type wireToolParams struct {
	Type       string                       `json:"type"`
	Properties map[string]wireParamProperty `json:"properties"`
	Required   []string                     `json:"required"`
}

// wireParamProperty is a single parameter definition within the parameter schema.
type wireParamProperty struct {
	Type        string         `json:"type"`
	Description string         `json:"description,omitempty"`
	Items       *wireParamItem `json:"items,omitempty"`
}

// wireParamItem is the schema of each item of an array parameter.
type wireParamItem struct {
	Type string `json:"type"`
}

// toWireMessages converts the domain message history to OpenAI wire messages.
// System is prepended as role:system if non-empty. RoleToolCall messages become
// assistant messages with tool_calls; if the immediately preceding message is already
// an assistant message it is reused (merging text + tool_calls on one object).
// RoleToolResult becomes role:tool with tool_call_id. A RoleThinking row, which
// only the Anthropic API reads, is left out.
func toWireMessages(system string, msgs []domain.Message) ([]wireMessage, error) {
	var result []wireMessage

	if system != "" {
		result = append(result, wireMessage{Role: "system", Content: system})
	}

	for _, msg := range msgs {
		switch msg.Role {
		case domain.RoleUser:
			c, ok := msg.Content.(domain.TextContent)
			if !ok {
				return nil, fmt.Errorf("user message content is %T, want TextContent", msg.Content)
			}
			result = append(result, wireMessage{Role: "user", Content: c.Text})

		case domain.RoleAssistant:
			c, ok := msg.Content.(domain.TextContent)
			if !ok {
				return nil, fmt.Errorf("assistant message content is %T, want TextContent", msg.Content)
			}
			result = append(result, wireMessage{Role: "assistant", Content: c.Text})

		case domain.RoleToolCall:
			c, ok := msg.Content.(domain.ToolCallContent)
			if !ok {
				return nil, fmt.Errorf("tool_call message content is %T, want ToolCallContent", msg.Content)
			}
			argsJSON, err := json.Marshal(c.Args)
			if err != nil {
				return nil, fmt.Errorf("marshal tool_call args: %w", err)
			}
			tc := wireToolCall{
				ID:   c.CallID,
				Type: "function",
				Function: wireToolFunction{
					Name:      c.Tool,
					Arguments: string(argsJSON),
				},
			}
			// Merge into the preceding assistant message if one exists, otherwise create a new one.
			if len(result) > 0 && result[len(result)-1].Role == "assistant" {
				last := &result[len(result)-1]
				last.ToolCalls = append(last.ToolCalls, tc)
			} else {
				result = append(result, wireMessage{
					Role:      "assistant",
					ToolCalls: []wireToolCall{tc},
				})
			}

		case domain.RoleThinking:
			// A thinking block is the Anthropic API's own; chat completions has
			// no place for it.
			continue

		case domain.RoleToolResult:
			c, ok := msg.Content.(domain.ToolResultContent)
			if !ok {
				return nil, fmt.Errorf("tool_result message content is %T, want ToolResultContent", msg.Content)
			}
			result = append(result, wireMessage{
				Role:       "tool",
				Content:    c.Output,
				ToolCallID: c.CallID,
			})

		default:
			return nil, fmt.Errorf("unknown role: %q", msg.Role)
		}
	}

	return result, nil
}

// toWireTools converts the port tool definitions to the OpenAI API tool format.
func toWireTools(tools []ports.ToolDef) []wireTool {
	result := make([]wireTool, 0, len(tools))
	for _, t := range tools {
		props := make(map[string]wireParamProperty, len(t.Params))
		required := make([]string, 0)
		for _, p := range t.Params {
			props[p.Name] = wireParam(p)
			if p.Required {
				required = append(required, p.Name)
			}
		}
		result = append(result, wireTool{
			Type: "function",
			Function: wireToolDetails{
				Name:        t.Name,
				Description: t.Description,
				Parameters: wireToolParams{
					Type:       "object",
					Properties: props,
					Required:   required,
				},
			},
		})
	}
	return result
}

// wireParam is the schema of one parameter: a list of strings for a repeated
// chat flag, a string for every other parameter.
func wireParam(p ports.ToolParam) wireParamProperty {
	if p.Repeated {
		return wireParamProperty{Type: "array", Description: p.Description, Items: &wireParamItem{Type: "string"}}
	}
	return wireParamProperty{Type: "string", Description: p.Description}
}
