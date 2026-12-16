package serialization

import (
	"encoding/json"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validationPayload is the body a validation rejection of two failed nodes
// stores, encoded by the same encoder the legs use.
func validationPayload(t *testing.T) []byte {
	t.Helper()
	return []byte(encode(t, ports.ReleaseRejection{
		Shape:           ports.RejectionShapeValidation,
		ReleaseID:       "rel-7",
		Reason:          pkg_model.RejectReasonValidationFailed,
		AggregateStatus: "failed",
		FailingNodes:    []string{"model.core.fct_orders", "model.core.dim_users"},
		PerNode: []ports.RejectedNode{
			{NodeID: "model.core.fct_orders", Status: "failed", DBTLogURI: "s3://b/l/fct.log", RunResultsURI: "s3://b/rr/fct.json", FilePath: "models/fct_orders.sql", Project: "core", NodeType: "model", ValidationOp: pkg_model.ValidationOpBuildFromSQL,
				ChangedAncestors: []ports.ChangedAncestor{{NodeID: "model.core.stg", Depth: 1}}},
			{NodeID: "model.core.dim_users", Status: "failed", DBTLogURI: "s3://b/l/dim.log", Project: "core"},
		},
		Repo: "org/core", CommitSHA: "abc", CodeBundleURI: "s3://b/bundle",
	}))
}

func decodeObject(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	return m
}

func perNode(t *testing.T, m map[string]any, nodeID string) map[string]any {
	t.Helper()
	for _, n := range m["per_node"].([]any) {
		entry := n.(map[string]any)
		if entry["node_id"] == nodeID {
			return entry
		}
	}
	t.Fatalf("no per_node entry for %s", nodeID)
	return nil
}

func TestEraseFailureText_BlanksTheNamedNodesLogAddressesAndKeepsTheRest(t *testing.T) {
	out, changed, err := ReleaseRejectedJSON{}.EraseFailureText(validationPayload(t), releasecheck.Nodes("model.core.fct_orders"), false)

	require.NoError(t, err)
	assert.True(t, changed)
	m := decodeObject(t, out)
	fct := perNode(t, m, "model.core.fct_orders")
	assert.Equal(t, "", fct["dbt_log_uri"])
	assert.Equal(t, "", fct["run_results_uri"])
	assert.Equal(t, "failed", fct["status"])
	assert.Equal(t, "models/fct_orders.sql", fct["file_path"])
	assert.Equal(t, "build_from_sql", fct["validation_op"])
	assert.Len(t, fct["changed_ancestors"], 1)
	assert.Equal(t, "s3://b/l/dim.log", perNode(t, m, "model.core.dim_users")["dbt_log_uri"])
	assert.Equal(t, "validation_failed", m["reason"])
	assert.Equal(t, []any{"model.core.fct_orders", "model.core.dim_users"}, m["failing_nodes"])
	assert.Equal(t, []any{}, m["missing_nodes"])
}

func TestEraseFailureText_BlanksAParseNodesDetailAndTheErrorDetail(t *testing.T) {
	payload := []byte(encode(t, ports.ReleaseRejection{
		Shape: ports.RejectionShapeParse, ReleaseID: "rel-1", Reason: pkg_model.RejectReasonInvalidSQL,
		ErrorDetail:  "Expecting ). near 'alice@example.com'",
		FailingNodes: []string{"svc.sch.a"},
		PerNode:      []ports.RejectedNode{{NodeID: "svc.sch.a", Status: "failed", Kind: "invalid_sql", Detail: "Expecting ). near 'alice@example.com'"}},
	}))

	out, changed, err := ReleaseRejectedJSON{}.EraseFailureText(payload, releasecheck.Nodes("svc.sch.a"), true)

	require.NoError(t, err)
	assert.True(t, changed)
	m := decodeObject(t, out)
	assert.Equal(t, "", m["error_detail"])
	a := perNode(t, m, "svc.sch.a")
	assert.Equal(t, "", a["detail"])
	assert.Equal(t, "invalid_sql", a["kind"])
}

func TestEraseFailureText_ATableCheckRejectionLosesItsErrorDetail(t *testing.T) {
	payload := []byte(encode(t, ports.ReleaseRejection{
		Shape: ports.RejectionShapeTableCheck, ReleaseID: "rel-1", Reason: pkg_model.RejectReasonProductionTablesNotChecked,
		ErrorDetail: "Could not learn which tables production holds: connection refused",
	}))

	out, changed, err := ReleaseRejectedJSON{}.EraseFailureText(payload, releasecheck.AllNodes(), true)

	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, "", decodeObject(t, out)["error_detail"])
}

func TestEraseFailureText_ASecondFailedLogErasureChangesNothing(t *testing.T) {
	once, _, err := ReleaseRejectedJSON{}.EraseFailureText(validationPayload(t), releasecheck.AllNodes(), true)
	require.NoError(t, err)

	twice, changed, err := ReleaseRejectedJSON{}.EraseFailureText(once, releasecheck.AllNodes(), true)

	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, once, twice)
}

func TestEraseFailureText_ANodeThePayloadDoesNotNameChangesNothing(t *testing.T) {
	payload := validationPayload(t)

	out, changed, err := ReleaseRejectedJSON{}.EraseFailureText(payload, releasecheck.Nodes("model.core.other"), false)

	require.NoError(t, err)
	assert.False(t, changed)
	assert.Equal(t, payload, out)
}

func TestEraseFailureText_RefusesABodyThatIsNotAnObject(t *testing.T) {
	_, _, err := ReleaseRejectedJSON{}.EraseFailureText([]byte(`[1,2]`), releasecheck.AllNodes(), true)
	assert.Error(t, err)
}
