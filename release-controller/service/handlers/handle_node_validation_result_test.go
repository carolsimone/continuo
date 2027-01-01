package handlers_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestHandleNodeValidationResult_UpsertsOneNode verifies that a single
// validation.result:v1 (kind=node) event is projected onto the release's
// per_node_results read model, so the UI count can climb 0→N as nodes settle
// mid-validation rather than jumping straight from 0 to N on the terminal
// validation.result:v1 (kind=complete).
func TestHandleNodeValidationResult_UpsertsOneNode(t *testing.T) {
	deps, store := seedToValidating(t, "rA")

	err := handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "rA",
		Stage:     "validation",
		NodeID:    "a",
		Status:    "ok",
		DBTLogURI: "s3://a",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)

	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Equal(t, "a", got[0].NodeID)
	assert.Equal(t, "ok", got[0].Status)
	assert.Equal(t, "validation", got[0].Stage)
	assert.Equal(t, "s3://a", got[0].DBTLogURI)
}

// TestHandleNodeValidationResult_KeepsTheNodesDuration verifies the time a
// node's Job ran, which the kind=node message carries, is stored on the node's
// result for the release page to show.
func TestHandleNodeValidationResult_KeepsTheNodesDuration(t *testing.T) {
	deps, store := seedToValidating(t, "rA")

	require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID:  "rA",
		Stage:      "validation",
		NodeID:     "a",
		Status:     "ok",
		DurationMS: 2000,
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Equal(t, int64(2000), got[0].DurationMS)
}

// TestNodeValidationResultInput_DecodesDurationMS pins the wire key execution-controller
// writes the node's run time under.
func TestNodeValidationResultInput_DecodesDurationMS(t *testing.T) {
	var in handlers.NodeValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"node","release_id":"rA","node_id":"a","status":"ok","duration_ms":2000}`), &in))
	assert.Equal(t, int64(2000), in.DurationMS)
}

// TestHandleNodeValidationResult_KeepsTheNodesWarnings verifies the warnings a
// node's Job gave are stored on the node's result, for a node that passed and
// for one that failed.
func TestHandleNodeValidationResult_KeepsTheNodesWarnings(t *testing.T) {
	warnings := []string{"a.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."}
	for _, status := range []string{"ok", "failed"} {
		t.Run(status, func(t *testing.T) {
			deps, store := seedToValidating(t, "rA")

			require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
				ReleaseID: "rA", Stage: "validation", NodeID: "a", Status: status, Warnings: warnings,
			}))

			r, err := store.GetRelease("rA")
			require.NoError(t, err)
			got := r.PerNodeResults()
			require.Len(t, got, 1)
			assert.Equal(t, warnings, got[0].Warnings)
		})
	}
}

// TestNodeValidationResultInput_DecodesWarnings pins the wire key execution-controller
// writes a node's warnings under, and that a message of an execution-controller that
// knows no warnings has none.
func TestNodeValidationResultInput_DecodesWarnings(t *testing.T) {
	var in handlers.NodeValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"node","release_id":"rA","node_id":"a","status":"ok","warnings":["a.total: no size"]}`), &in))
	assert.Equal(t, []string{"a.total: no size"}, in.Warnings)

	var older handlers.NodeValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"node","release_id":"rA","node_id":"a","status":"ok"}`), &older))
	assert.Empty(t, older.Warnings)
}

// TestHandleNodeValidationResult_ANodeThatNeverRanHasNoDuration verifies a
// message with no duration (a skipped node, or one that failed before its Job
// started) stores zero.
func TestHandleNodeValidationResult_ANodeThatNeverRanHasNoDuration(t *testing.T) {
	deps, store := seedToValidating(t, "rA")

	require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "rA", Stage: "validation", NodeID: "a", Status: "skipped",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Zero(t, got[0].DurationMS)
}

// TestHandleNodeValidationResult_StampsNodeTypeFromCandidateTopology verifies
// that a projected per-node result carries the node's NodeType as the
// candidate topology declares it, so a reader can tell a test's bind check
// from a model's build without a separate topology lookup.
func TestHandleNodeValidationResult_StampsNodeTypeFromCandidateTopology(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA", Status: "ok",
	}))
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", UpstreamUniqueIDs: []string{}},
			{UniqueID: "test.p.not_null_a_id.1", ProjectName: "svc-a", NodeType: "dbt-test", UpstreamUniqueIDs: []string{"a"}},
		}),
	}))

	err := handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "rA",
		Stage:     "validation",
		NodeID:    "test.p.not_null_a_id.1",
		Status:    "ok",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)

	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Equal(t, "test.p.not_null_a_id.1", got[0].NodeID)
	assert.Equal(t, "dbt-test", got[0].NodeType)
}

// TestHandleNodeValidationResult_UnknownReleaseDropsCleanly guards against a
// stale or duplicate validation.result:v1 (kind=node) message whose release row no
// longer exists (e.g. it was pruned, or the message was reclaimed from a
// previous consumer for a deleted release). The handler must ack and drop
// rather than dereference a nil aggregate.
func TestHandleNodeValidationResult_UnknownReleaseDropsCleanly(t *testing.T) {
	deps, _ := newDeps(time.Unix(100, 0).UTC())

	err := handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "ghost",
		Stage:     "validation",
		NodeID:    "a",
		Status:    "ok",
	})
	require.NoError(t, err)
}

// A failed node's result keeps what its Job said of the failure (the wire's
// detail, such as a seed check's refusal), so the release shows why it failed.
func TestHandleNodeValidationResult_KeepsAFailedNodesDetail(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	var in handlers.NodeValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"node","release_id":"rA","stage":"validation","node_id":"a",`+
		`"status":"failed","detail":"seed a: a value does not fit its column's type: column code, line 3: 'EURO' is 4 characters long, longer than varchar(3) allows"}`), &in))

	require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, in))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Equal(t, "seed a: a value does not fit its column's type: column code, line 3: 'EURO' is 4 characters long, longer than varchar(3) allows", got[0].Detail)
}

// TestHandleNodeValidationResult_KeepsTheNodesAttempt verifies the attempt a
// node's result names (attempt_id, the wire key execution-controller writes
// it under), whose log the customer's bucket holds, is stored on the node's
// result, so the release page can open that log through the worker.
func TestHandleNodeValidationResult_KeepsTheNodesAttempt(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	var in handlers.NodeValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"node","release_id":"rA","stage":"validation","node_id":"a","status":"ok","attempt_id":"8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21"}`), &in))

	require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, in))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	got := r.PerNodeResults()
	require.Len(t, got, 1)
	assert.Equal(t, "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", got[0].AttemptID)
	assert.Empty(t, got[0].DBTLogURI)
}

// TestHandleNodeValidationResult_ALateMessageBringsNoErasedTextBack verifies that a
// node's own message is dropped once the check has ended with the node's result: a
// failed-log erasure may have removed the failure text since, and the message still
// holds it.
func TestHandleNodeValidationResult_ALateMessageBringsNoErasedTextBack(t *testing.T) {
	deps, store, _ := failedLogErasureDeps(t)
	store.SeedRelease(rejectedCandidate(t, "rel-1", "a"))
	_, err := handlers.EraseTenant(context.Background(), deps, tenantInput("ticket-42", false))
	require.NoError(t, err)

	require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "rel-1", Stage: "validation", NodeID: "a", Status: "failed", DurationMS: 40,
		DBTLogURI: "s3://b/rel-1/a.log", RunResultsURI: "s3://b/rel-1/a.json", Detail: "a failed for alice@example.com",
	}))

	r, err := store.GetRelease("rel-1")
	require.NoError(t, err)
	assert.Equal(t, []releasecheck.NodeValidationResult{{Stage: "validation", NodeID: "a", Status: "failed", DurationMS: 40}}, r.PerNodeResults())
}

// TestHandleNodeValidationResult_ALateMessageFillsTheResultAnEndedCheckLacks verifies
// that a check which ended without a node's result, since the execution-controller that
// sent the terminal message knows no per_node, still takes it from the node's own
// message.
func TestHandleNodeValidationResult_ALateMessageFillsTheResultAnEndedCheckLacks(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{{NodeID: "a", Status: "ok"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: "rA", AggregateStatus: "ok"}))

	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{{NodeID: "b", Status: "ok"}})

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusPromoted, r.Status())
	require.Len(t, r.PerNodeResults(), 2)
	assert.Equal(t, "b", r.PerNodeResults()[1].NodeID)
}
