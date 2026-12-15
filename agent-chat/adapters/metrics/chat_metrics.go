// Package metrics holds agent-chat's own Prometheus series.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/carolsimone/continuo/agent-chat/service/ports"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// ChatMetrics counts the chat's model answers by how they ended. Its series
// carry no tenant label: agent-chat has no notion of a tenant, and each
// install serves one.
type ChatMetrics struct {
	answers *prometheus.CounterVec
}

var _ ports.ChatMetrics = (*ChatMetrics)(nil)

// NewChatMetrics registers continuo_chat_model_answers_total on reg.
func NewChatMetrics(reg *pkgmetrics.Registry) *ChatMetrics {
	m := &ChatMetrics{
		answers: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_chat_model_answers_total",
			Help: "Model answers of the chat, counted when the answer ends, by the model that answered, how the answer ended (stop_reason: tool_use for an answer that calls a tool, end_turn for a complete answer, max_tokens for one cut off at its token limit, refusal for a Model refusal) and the refusal category (none for every answer that is no refusal, and for a refusal that names none). The OpenAI adapters report tool_use or end_turn for every answer they parse.",
		}, []string{"model", "stop_reason", "category"}),
	}
	reg.Register(m.answers)
	return m
}

// Answer counts one model answer.
func (m *ChatMetrics) Answer(model string, stopReason ports.StopReason, category string) {
	m.answers.WithLabelValues(model, string(stopReason), category).Inc()
}
