package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/agent-chat/service/ports"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// The answers counter carries the model, how the answer ended and the refusal
// category, and the component label the registry adds, with no tenant label.
func TestChatMetrics_AnswersCarryTheirLabels(t *testing.T) {
	reg := pkgmetrics.New("agent-chat")
	m := NewChatMetrics(reg)

	m.Answer("claude-opus-5-5", ports.StopToolUse, ports.RefusalNone)
	m.Answer("claude-opus-5-5", ports.StopToolUse, ports.RefusalNone)
	m.Answer("claude-opus-5-5", ports.StopRefusal, "cyber")
	m.Answer("claude-haiku-5-5", ports.StopMaxTokens, ports.RefusalNone)

	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`continuo_chat_model_answers_total{category="none",component="agent-chat",model="claude-opus-5-5",stop_reason="tool_use"} 2`,
		`continuo_chat_model_answers_total{category="cyber",component="agent-chat",model="claude-opus-5-5",stop_reason="refusal"} 1`,
		`continuo_chat_model_answers_total{category="none",component="agent-chat",model="claude-haiku-5-5",stop_reason="max_tokens"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output lacks %q", want)
		}
	}
}
