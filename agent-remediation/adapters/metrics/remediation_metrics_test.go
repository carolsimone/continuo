package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// scrape returns what reg's /metrics handler serves.
func scrape(reg *pkgmetrics.Registry) string {
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

func requireSeries(t *testing.T, body string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(body, w) {
			t.Errorf("metrics output lacks %q", w)
		}
	}
}

// Every counter carries the tenant, the flow, the type and its own labels, and
// the component label the registry adds.
func TestRemediationMetrics_CountersCarryTheirLabels(t *testing.T) {
	reg := pkgmetrics.New("agent-remediation")
	m := NewRemediationMetrics(reg)

	m.Try("acme", "rejected-release", "dbt-compile", "passed")
	m.Try("acme", "rejected-release", "dbt-compile", "passed")
	m.Try("acme", "rejected-release", "dbt-validation", "gate_failed")
	m.Draft("acme", "rejected-release", "dbt-compile", "revised")
	m.Draft("acme", "rejected-release", "dbt-compile", "passed")
	m.Outcome("acme", "rejected-release", "dbt-validation", "handed_over", "tries_spent")
	m.Outcome("acme", "rejected-release", "dbt-compile", "fixed", "")
	m.Outcome("acme", "rejected-release", "none", "handed_over", "no_type")
	m.SystemFailure("acme", "rejected-release", "step_failures")
	m.Tokens("acme", "rejected-release", "dbt-compile", "in", 100)
	m.Tokens("acme", "rejected-release", "dbt-compile", "in", 50)
	m.Tokens("acme", "rejected-release", "dbt-compile", "out", 20)
	m.Answer("acme", "rejected-release", "dbt-compile", "claude-opus-5-5", "tool_use", "none")
	m.Answer("acme", "rejected-release", "dbt-compile", "claude-opus-5-5", "refusal", "cyber")
	m.Answer("acme", "rejected-release", "dbt-compile", "claude-opus-5-5", "refusal", "cyber")

	requireSeries(t, scrape(reg),
		`continuo_remediation_tries_total{component="agent-remediation",flow="rejected-release",result="passed",tenant="acme",type="dbt-compile"} 2`,
		`continuo_remediation_tries_total{component="agent-remediation",flow="rejected-release",result="gate_failed",tenant="acme",type="dbt-validation"} 1`,
		`continuo_remediation_drafts_total{component="agent-remediation",flow="rejected-release",result="revised",tenant="acme",type="dbt-compile"} 1`,
		`continuo_remediation_drafts_total{component="agent-remediation",flow="rejected-release",result="passed",tenant="acme",type="dbt-compile"} 1`,
		`continuo_remediation_outcomes_total{component="agent-remediation",flow="rejected-release",outcome="handed_over",reason="tries_spent",tenant="acme",type="dbt-validation"} 1`,
		`continuo_remediation_outcomes_total{component="agent-remediation",flow="rejected-release",outcome="fixed",reason="",tenant="acme",type="dbt-compile"} 1`,
		`continuo_remediation_outcomes_total{component="agent-remediation",flow="rejected-release",outcome="handed_over",reason="no_type",tenant="acme",type="none"} 1`,
		`continuo_remediation_system_failures_total{component="agent-remediation",flow="rejected-release",reason="step_failures",tenant="acme"} 1`,
		`continuo_remediation_model_tokens_total{component="agent-remediation",direction="in",flow="rejected-release",tenant="acme",type="dbt-compile"} 150`,
		`continuo_remediation_model_tokens_total{component="agent-remediation",direction="out",flow="rejected-release",tenant="acme",type="dbt-compile"} 20`,
		`continuo_remediation_model_answers_total{category="none",component="agent-remediation",flow="rejected-release",model="claude-opus-5-5",stop_reason="tool_use",tenant="acme",type="dbt-compile"} 1`,
		`continuo_remediation_model_answers_total{category="cyber",component="agent-remediation",flow="rejected-release",model="claude-opus-5-5",stop_reason="refusal",tenant="acme",type="dbt-compile"} 2`,
	)
}

// The stage histogram observes seconds in the buckets from 0.1 s to an hour,
// and a flow-level stage has an empty type.
func TestRemediationMetrics_StageObservesSecondsInItsBuckets(t *testing.T) {
	reg := pkgmetrics.New("agent-remediation")
	m := NewRemediationMetrics(reg)

	m.Stage("acme", "rejected-release", "dbt-compile", "propose", 2*time.Second)
	m.Stage("acme", "rejected-release", "dbt-compile", "propose", 20*time.Second)
	m.Stage("acme", "rejected-release", "", "gate", 10*time.Minute)

	requireSeries(t, scrape(reg),
		`continuo_remediation_stage_seconds_bucket{component="agent-remediation",flow="rejected-release",stage="propose",tenant="acme",type="dbt-compile",le="1"} 0`,
		`continuo_remediation_stage_seconds_bucket{component="agent-remediation",flow="rejected-release",stage="propose",tenant="acme",type="dbt-compile",le="5"} 1`,
		`continuo_remediation_stage_seconds_bucket{component="agent-remediation",flow="rejected-release",stage="propose",tenant="acme",type="dbt-compile",le="60"} 2`,
		`continuo_remediation_stage_seconds_count{component="agent-remediation",flow="rejected-release",stage="propose",tenant="acme",type="dbt-compile"} 2`,
		`continuo_remediation_stage_seconds_sum{component="agent-remediation",flow="rejected-release",stage="propose",tenant="acme",type="dbt-compile"} 22`,
		`continuo_remediation_stage_seconds_bucket{component="agent-remediation",flow="rejected-release",stage="gate",tenant="acme",type="",le="900"} 1`,
		`continuo_remediation_stage_seconds_bucket{component="agent-remediation",flow="rejected-release",stage="gate",tenant="acme",type="",le="3600"} 1`,
	)
}
