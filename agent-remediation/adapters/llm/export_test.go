package llm

import (
	"net/http"
	"time"

	"github.com/carolsimone/continuo/agent-remediation/service/ports"
)

// NewAnthropicWithIdleLimit is the Anthropic provider with an idle limit of
// idle instead of anthropicIdleLimit, so a test of the limit runs in
// milliseconds.
func NewAnthropicWithIdleLimit(baseURL, apiKey, model string, client *http.Client, idle time.Duration) ports.LLMProvider {
	p := newAnthropic(baseURL, apiKey, model, client)
	p.idle = idle
	return p
}
