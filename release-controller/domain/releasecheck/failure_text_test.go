package releasecheck_test

import (
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rejectedWithText is a candidate rejected for two failed nodes, whose results
// hold each node's failure text and log addresses beside an ok node's log.
func rejectedWithText(t *testing.T) *releasecheck.Check {
	t.Helper()
	r := candidate(t)
	validating(t, r)
	r.RecordValidationResults([]releasecheck.NodeValidationResult{
		{NodeID: "model.core.fct_orders", Status: "failed", DBTLogURI: "s3://b/logs/fct_orders.log", RunResultsURI: "s3://b/rr/fct_orders.json", DurationMS: 1200, FilePath: "models/fct_orders.sql", NodeType: "model", Detail: "column alice@example.com does not exist"},
		{NodeID: "model.core.dim_users", Status: "failed", DBTLogURI: "s3://b/logs/dim_users.log", DurationMS: 800, NodeType: "model", Detail: "division by zero"},
		{NodeID: "model.core.stg_users", Status: "ok", DBTLogURI: "s3://b/logs/stg_users.log", DurationMS: 300},
	})
	r.RecordStageResults("seed_build", []releasecheck.NodeValidationResult{
		{NodeID: "seed.core.countries", Status: "ok", DurationMS: 50},
	})
	require.NoError(t, r.Fail("validation_failed", "2 nodes failed: model.core.fct_orders, model.core.dim_users", []string{"model.core.fct_orders", "model.core.dim_users"}, t0))
	return r
}

func resultOf(t *testing.T, r *releasecheck.Check, nodeID string) releasecheck.NodeValidationResult {
	t.Helper()
	for _, n := range r.PerNodeResults() {
		if n.NodeID == nodeID {
			return n
		}
	}
	t.Fatalf("no result for %s", nodeID)
	return releasecheck.NodeValidationResult{}
}

func TestEraseFailureText_OneNodeKeepsTheOtherNodesTextAndEveryStatus(t *testing.T) {
	r := rejectedWithText(t)

	erased := r.EraseFailureText(releasecheck.Nodes("model.core.fct_orders"))

	assert.Equal(t, releasecheck.FailedLogErasureCounts{Results: 1, Detail: true}, erased)
	assert.Equal(t, 2, erased.Messages())
	fct := resultOf(t, r, "model.core.fct_orders")
	assert.Equal(t, releasecheck.NodeValidationResult{
		Stage: "validation", NodeID: "model.core.fct_orders", Status: "failed", DurationMS: 1200, FilePath: "models/fct_orders.sql", NodeType: "model",
	}, fct, "the node keeps its status, timing, file and type; its failure text and log addresses are gone")
	dim := resultOf(t, r, "model.core.dim_users")
	assert.Equal(t, "division by zero", dim.Detail)
	assert.Equal(t, "s3://b/logs/dim_users.log", dim.DBTLogURI)
	assert.Equal(t, "s3://b/logs/stg_users.log", resultOf(t, r, "model.core.stg_users").DBTLogURI)
	assert.Empty(t, r.FailDetail(), "the failure detail may quote the named node's error")
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "validation_failed", r.FailReason())
	assert.Equal(t, []string{"model.core.fct_orders", "model.core.dim_users"}, r.FailingNodes())
	assert.Len(t, r.PerNodeResults(), 4)
}

func TestEraseFailureText_ANodeTheCheckDidNotFailOnKeepsTheFailureDetail(t *testing.T) {
	r := rejectedWithText(t)

	erased := r.EraseFailureText(releasecheck.Nodes("model.core.stg_users"))

	assert.Equal(t, releasecheck.FailedLogErasureCounts{Results: 1}, erased, "an ok node's log address is erased too")
	assert.Empty(t, resultOf(t, r, "model.core.stg_users").DBTLogURI)
	assert.Equal(t, "2 nodes failed: model.core.fct_orders, model.core.dim_users", r.FailDetail())
}

func TestEraseFailureText_AllNodesBlanksEveryResultAndTheFailureDetail(t *testing.T) {
	r := rejectedWithText(t)

	erased := r.EraseFailureText(releasecheck.AllNodes())

	assert.Equal(t, releasecheck.FailedLogErasureCounts{Results: 3, Detail: true}, erased, "the seed result held no text")
	for _, n := range r.PerNodeResults() {
		assert.Empty(t, n.Detail, n.NodeID)
		assert.Empty(t, n.DBTLogURI, n.NodeID)
		assert.Empty(t, n.RunResultsURI, n.NodeID)
		assert.NotEmpty(t, n.Status, n.NodeID)
	}
	assert.Empty(t, r.FailDetail())
	assert.Equal(t, int64(1200), resultOf(t, r, "model.core.fct_orders").DurationMS)
}

func TestEraseFailureText_ASecondFailedLogErasureRemovesNothing(t *testing.T) {
	r := rejectedWithText(t)
	r.EraseFailureText(releasecheck.AllNodes())

	assert.True(t, r.EraseFailureText(releasecheck.AllNodes()).IsZero())
	assert.True(t, r.FailureTextIn(releasecheck.AllNodes()).IsZero())
}

func TestFailureTextIn_CountsWithoutChangingTheCheck(t *testing.T) {
	r := rejectedWithText(t)

	found := r.FailureTextIn(releasecheck.Nodes("model.core.dim_users", "model.core.unknown"))

	assert.Equal(t, releasecheck.FailedLogErasureCounts{Results: 1, Detail: true}, found)
	assert.Equal(t, "division by zero", resultOf(t, r, "model.core.dim_users").Detail)
	assert.NotEmpty(t, r.FailDetail())
}

func TestFailedLogErasureScope_CoversFailDetail(t *testing.T) {
	failing := []string{"model.core.fct_orders"}
	assert.True(t, releasecheck.AllNodes().CoversFailDetail(nil), "the whole tenant's failed-log erasure blanks every failure detail")
	assert.True(t, releasecheck.Nodes("model.core.fct_orders").CoversFailDetail(failing))
	assert.False(t, releasecheck.Nodes("model.core.dim_users").CoversFailDetail(failing))
	assert.False(t, releasecheck.Nodes("model.core.dim_users").CoversFailDetail(nil))
	assert.True(t, releasecheck.Nodes("a").Covers("a"))
	assert.False(t, releasecheck.Nodes("a").Covers("b"))
	assert.True(t, releasecheck.AllNodes().Covers("anything"))
}

func TestEraseFailureText_AFixKeepsNoRejectionPayloadAndErasesItsResults(t *testing.T) {
	r := fix(t)
	validating(t, r)
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.fct_orders", Status: "failed", Detail: "boom", DBTLogURI: "s3://b/l"})
	require.NoError(t, r.Fail("validation_failed", "model.core.fct_orders failed", []string{"model.core.fct_orders"}, t0))

	erased := r.EraseFailureText(releasecheck.Nodes("model.core.fct_orders"))

	assert.Equal(t, releasecheck.FailedLogErasureCounts{Results: 1, Detail: true}, erased)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
}
