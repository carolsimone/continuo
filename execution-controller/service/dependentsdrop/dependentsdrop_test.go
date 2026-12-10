package dependentsdrop_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/dependentsdrop"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The drop's block (continuo-python-runtime 0.16.0 and later) names each
// object it dropped, failed to drop or skipped; a failed drop still reports
// the others.
func TestResult_ReadsWhatTheDropDidToEachObject(t *testing.T) {
	drops, err := dependentsdrop.Result(`{"schema_version":1,"status":"error","message":"drop_failed: could not drop bi.fx_daily (Access Denied)","failures":1,` +
		`"unique_id":"analytics.seed","reason":"drop_failed","op":"drop_dependents","drop_semantics":"late_binding",` +
		`"dropped":[{"schema":"bi","name":"fx_report","kind":"view","depth":2}],"skipped":["bi.Old_View"],` +
		`"failed":[{"schema":"bi","name":"fx_daily","kind":"view","depth":1,"error":"Access Denied"}]}`)
	require.NoError(t, err)
	assert.Equal(t, []seedreload.Drop{
		{Schema: "bi", Name: "fx_report", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeDropped},
		{Schema: "bi", Name: "fx_daily", Kind: "view", Outcome: pkgmodel.DependentsDropOutcomeFailed, Error: "Access Denied"},
		{Schema: "bi", Name: "Old_View", Outcome: pkgmodel.DependentsDropOutcomeSkipped},
	}, drops)
}

// A drop that tried no object is an error with the block's message: the
// warehouse was not reached, its listing failed, or the op could not run.
func TestResult_ADropThatTriedNothingIsAnError(t *testing.T) {
	for name, c := range map[string]struct{ block, want string }{
		"unreachable": {`{"schema_version":1,"status":"error","message":"warehouse_unreachable: connection refused","failures":1,` +
			`"unique_id":"analytics.seed","reason":"warehouse_unreachable","op":"drop_dependents","drop_semantics":"late_binding","dropped":[],"skipped":[],"failed":[]}`,
			"warehouse_unreachable: connection refused"},
		"listing failed": {`{"schema_version":1,"status":"error","message":"listing the objects that read analytics.seed failed: boom","failures":1,` +
			`"unique_id":"analytics.seed","op":"drop_dependents","drop_semantics":"late_binding","dropped":[],"skipped":[],"failed":[]}`,
			"listing the objects that read analytics.seed failed: boom"},
		"no block":   {"", "the drop printed no result"},
		"another op": {`{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x","op":"dependents_check","checked":true}`, "the drop printed no drop result"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := dependentsdrop.Result(c.block)
			require.Error(t, err)
			assert.Equal(t, c.want, err.Error())
		})
	}
}
