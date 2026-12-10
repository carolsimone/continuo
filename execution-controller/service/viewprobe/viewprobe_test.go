package viewprobe_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/viewprobe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func block(checked bool, views string) string {
	if !checked {
		return `{"schema_version":1,"status":"success","message":"warehouse_unreachable: connection refused","failures":0,` +
			`"unique_id":"analytics.fx_rates","op":"probe_views","checked":false,"views":[],"reason":"warehouse_unreachable"}`
	}
	return `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"analytics.fx_rates",` +
		`"op":"probe_views","checked":true,"views":` + views + `}`
}

// The probe's result block gives each view's answer; a block that is no
// probe result, or says the warehouse was not reached, gives the reason the
// views are not probed.
func TestAnswers_ReadsEachViewsAnswerOrWhyThereIsNone(t *testing.T) {
	got, err := viewprobe.Answers(block(true, `[{"schema":"bi","name":"fx_rates_report","ok":false,"error":"VIEW_IS_STALE"}]`))
	require.NoError(t, err)
	assert.Equal(t, []seedreload.Probe{{Schema: "bi", Name: "fx_rates_report", Error: "VIEW_IS_STALE"}}, got)

	for name, tc := range map[string]struct{ block, want string }{
		"the warehouse is unreachable": {block(false, ""), "warehouse_unreachable: connection refused"},
		"the probe printed nothing":    {"", "the probe printed no result"},
		"another op's block":           {`{"schema_version":1,"status":"success","op":"dependents_check","checked":true}`, "the probe printed no probe result"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := viewprobe.Answers(tc.block)
			require.EqualError(t, err, tc.want)
		})
	}
}

// Each view outside the allowed set is answered not probed, with the reason.
func TestNotProbed_AnswersEachViewOutsideTheAllowedSet(t *testing.T) {
	facts := model.AttemptFacts{DependentsCheck: &seedreload.Findings{Checked: true, Dependents: []seedreload.Dependent{
		{Schema: "analytics", Name: "fx_rates_current", Allowed: true},
		{Schema: "bi", Name: "fx_rates_report"}}}}
	assert.Equal(t, []seedreload.Probe{{Schema: "bi", Name: "fx_rates_report", Error: "not probed: the view probe did not answer within 40s"}},
		viewprobe.NotProbed(facts, "the view probe did not answer within 40s"))
	assert.Nil(t, viewprobe.NotProbed(model.AttemptFacts{}, "x"))
}
