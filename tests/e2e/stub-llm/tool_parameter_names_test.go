package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// chat sends one user message with a single tool that declares the parameter
// name, as agent-chat's openai adapter does, and returns the stub's answer.
func chat(t *testing.T, parameter string) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"messages":[{"role":"user","content":"status of daily"}],
		"tools":[{"type":"function","function":{"name":"erase_attempts",
		"parameters":{"type":"object","properties":{"` + parameter + `":{"type":"string"}}}}}]}`
	rec := httptest.NewRecorder()
	handleChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	return rec
}

// Anthropic's API refuses a whole request when one parameter of one tool has a
// name outside its pattern, so the stub refuses it too: an end-to-end test then
// fails on a tool list no message could be sent with.
func TestChatCompletions_RefusesAParameterNameAnthropicsAPIRefuses(t *testing.T) {
	for _, name := range []string{"task-id>/<attempt>...", "schedule name", "", strings.Repeat("a", 65)} {
		rec := chat(t, name)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("parameter %q: status = %d, want 400", name, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), "erase_attempts") {
			t.Errorf("parameter %q: the error does not name the tool: %s", name, rec.Body.String())
		}
	}
}

func TestChatCompletions_AnswersAParameterNameAnthropicsAPIAccepts(t *testing.T) {
	for _, name := range []string{"schedule-name", "unique_id", "a.b", strings.Repeat("a", 64)} {
		rec := chat(t, name)
		if rec.Code != http.StatusOK {
			t.Errorf("parameter %q: status = %d, want 200: %s", name, rec.Code, rec.Body.String())
		}
	}
}
