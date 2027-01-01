package handlers_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rejectedPayload is the JSON shape released into release.rejected:v1.
type rejectedPayload struct {
	ReleaseID       string   `json:"release_id"`
	Reason          string   `json:"reason"`
	FailingNodes    []string `json:"failing_nodes"`
	MissingNodes    []string `json:"missing_nodes"`
	AggregateStatus string   `json:"aggregate_status"`
	Repo            string   `json:"repo"`
	CommitSHA       string   `json:"commit_sha"`
}

// seedToValidating advances a release from Received through Parsing to Validating.
// It uses ReceiveCandidate → AdvanceQueue → HandleParsedManifest(ok) with a
// two-node single-project topology (a → b, both svc-a) so that bootstrap with
// no prod snapshot does not trigger the cross-project upstream rejection.
// Returns the shared deps and fakeStore.
func seedToValidating(t *testing.T, releaseID string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	return seedToValidatingNodes(t, releaseID, release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"}},
	})
}

// seedToValidatingNodes is seedToValidating for a release of the nodes of topo.
func seedToValidatingNodes(t *testing.T, releaseID string, topo release.Topology) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	in := validRelease()
	in.ReleaseID = releaseID
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	// Simulate the compile leg completing (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   releaseID,
		Status:      "ok",
		TopologyRef: putTopology(t, deps, releaseID, topo),
	}))
	return deps, store
}

// seedValidationNodes projects each per-node validation result into the release
// read model through HandleNodeValidationResult, exactly as the
// validation.result:v1 (kind=node) rows do at runtime. A terminal message with no
// per_node, as an execution-controller that knows no per_node sends it, decides from
// the results stored this way.
func seedValidationNodes(t *testing.T, deps *handlers.Deps, releaseID string, nodes []handlers.NodeResult) {
	t.Helper()
	for _, n := range nodes {
		require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
			ReleaseID:     releaseID,
			Stage:         "validation",
			NodeID:        n.NodeID,
			Status:        n.Status,
			DBTLogURI:     n.DBTLogURI,
			RunResultsURI: n.RunResultsURI,
		}))
	}
}

// TestHandleValidationResult_MissingNode_AggregateOK_Promotes covers the only
// way a node can be absent from the store: the terminal message has no per_node
// (an execution-controller that knows none sent it), and the node's own message
// has not arrived. The decision must not block or treat
// the absent node as failing. Node "b" is never stored; because the authoritative
// aggregate_status is "ok" (the node actually passed), the release
// must PROMOTE and the missing node must not be fabricated as failing.
func TestHandleValidationResult_MissingNode_AggregateOK_Promotes(t *testing.T) {
	deps, store := seedToValidating(t, "rA")

	// Swap in a buffer-backed logger so the test can assert the missing-node
	// warn actually fires, instead of only inferring it from the promote outcome.
	var logBuf bytes.Buffer
	deps.Logger = slog.New(slog.NewTextHandler(&logBuf, nil))

	// Only node "a" projected; "b"'s own message has not arrived.
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{{NodeID: "a", Status: "ok"}})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(),
		"a missing audit row must not reject a release the aggregate says passed")
	assert.Empty(t, r.FailingNodes(), "the missing node must not be fabricated as failing")
	assert.Contains(t, logBuf.String(), "per-node audit missing nodes",
		"the missing-node warn must fire when deciding from aggregate_status")
}

// TestHandleValidationResult_MissingNode_AggregateFailed_Rejects verifies that a
// missing node does not itself count as failing, but the decision still rejects
// when the authoritative aggregate_status is not ok. Node "b" is absent and node
// "a" passed, so no present node is failing; the rejection rests entirely on
// aggregate_status.
func TestHandleValidationResult_MissingNode_AggregateFailed_Rejects(t *testing.T) {
	deps, store := seedToValidating(t, "rA")

	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{{NodeID: "a", Status: "ok"}})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "validation_failed", r.FailReason())
	assert.Empty(t, r.FailingNodes(), "no present node failed; rejection is driven by aggregate_status alone")
}

// TestHandleValidationResult_CompleteProjection_Promotes verifies that once every
// expected per-node result is stored and the aggregate is ok, the release
// promotes.
func TestHandleValidationResult_CompleteProjection_Promotes(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
}

// TestHandleValidationResult_FailedNodeInStore_Rejects verifies that a failed
// per-node result already stored in the read model drives a rejection naming
// that node, when the terminal event carries only the aggregate.
func TestHandleValidationResult_FailedNodeInStore_Rejects(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "failed", DBTLogURI: "s3://l"},
		{NodeID: "b", Status: "ok"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, []string{"a"}, r.FailingNodes())

	e := findEntry(t, store, streams.ReleaseRejectedV1)
	assert.JSONEq(t, string(e.Payload), string(r.RejectionPayload()),
		"the rejection payload stored on the release must match the one emitted on %s", streams.ReleaseRejectedV1)
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleValidationResult_SkippedNodeInStore_Rejects verifies that a per-node
// result with status "skipped" (emitted for a node whose upstream failed
// validation, so it never ran) is present in the store and counts as failing:
// the release rejects and names the skipped node. This is the read-model side of
// the execution-controller emitting a skip projection for every node its failure
// propagation skips, so the node is present rather than absent from the store.
func TestHandleValidationResult_SkippedNodeInStore_Rejects(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "failed", DBTLogURI: "s3://l"},
		{NodeID: "b", Status: "skipped"}, // downstream of the failed node; never ran
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	// Both the failed node and the skipped node are non-ok, so both are failing.
	assert.Equal(t, []string{"a", "b"}, r.FailingNodes())
}

// permutations returns every order of 0..n-1.
func permutations(n int) [][]int {
	if n == 0 {
		return [][]int{{}}
	}
	var out [][]int
	for _, p := range permutations(n - 1) {
		for at := 0; at <= len(p); at++ {
			out = append(out, slices.Insert(slices.Clone(p), at, n-1))
		}
	}
	return out
}

// TestHandleValidationResult_TheOrderOfTheMessagesChangesNothing delivers the messages
// of a leg, each node's own one and the terminal one, in every order. The moment the
// terminal message is handled the release check has ended, with the same status, texts,
// failing nodes, results and warnings and the same event in each order, and an own
// message that comes later changes none of it.
func TestHandleValidationResult_TheOrderOfTheMessagesChangesNothing(t *testing.T) {
	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", NodeType: "dbt-model", UpstreamUniqueIDs: []string{"a"}},
		{UniqueID: "c", ProjectName: "svc-a", NodeType: "dbt-model", UpstreamUniqueIDs: []string{}},
		{UniqueID: "d", ProjectName: "svc-a", NodeType: "dbt-test", UpstreamUniqueIDs: []string{"c"}},
	}
	stored := func(id, status, nodeType string) releasecheck.NodeValidationResult {
		return releasecheck.NodeValidationResult{Stage: "validation", NodeID: id, Status: status, NodeType: nodeType}
	}
	const noSize, tooSmall = "c.total: the SQL gives a number with no size", "a.code: the SQL gives varchar(50), the contract allows varchar(10)"
	warned := handlers.NodeValidationResultInput{NodeID: "c", Status: "ok", AttemptID: "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", DurationMS: 2000, Warnings: []string{noSize}}
	storedWarned := stored("c", "ok", "dbt-model")
	storedWarned.AttemptID, storedWarned.DurationMS, storedWarned.Warnings = warned.AttemptID, warned.DurationMS, warned.Warnings
	storedFailed := stored("a", "failed", "dbt-model")
	storedFailed.DBTLogURI, storedFailed.RunResultsURI, storedFailed.Detail = "s3://logs/a", "run-results/a.json", tooSmall

	passing := handlers.HandleValidationResultInput{AggregateStatus: "ok", PerNode: []handlers.NodeValidationResultInput{
		{NodeID: "a", Status: "ok"}, {NodeID: "b", Status: "ok"}, warned, {NodeID: "d", Status: "ok"}}}
	failing := handlers.HandleValidationResultInput{AggregateStatus: "failed", PerNode: []handlers.NodeValidationResultInput{
		{NodeID: "a", Status: "failed", DBTLogURI: "s3://logs/a", RunResultsURI: "run-results/a.json", Detail: tooSmall},
		{NodeID: "b", Status: "skipped"}, warned, {NodeID: "d", Status: "failed"}}}
	noSchema := handlers.HandleValidationResultInput{AggregateStatus: "failed", CandidateSchemaNotCreated: true, ErrorDetail: "permission denied",
		PerNode: []handlers.NodeValidationResultInput{{NodeID: "a", Status: "skipped"}, {NodeID: "b", Status: "skipped"}, {NodeID: "c", Status: "skipped"}, {NodeID: "d", Status: "skipped"}}}

	type ending struct {
		status         releasecheck.Status
		reason, detail string
		failing        []string
		results        []releasecheck.NodeValidationResult
		warnings       []releasecheck.Warning
	}
	warning := []releasecheck.Warning{{NodeID: "c", Message: noSize}}
	passed := ending{results: []releasecheck.NodeValidationResult{
		stored("a", "ok", "dbt-model"), stored("b", "ok", "dbt-model"), storedWarned, stored("d", "ok", "dbt-test")}, warnings: warning}
	failed := ending{reason: "validation_failed",
		detail:  "2 of 4 nodes failed validation: a (svc-a) and d (svc-a); 1 was skipped because an upstream failed; changed upstream of the failing nodes: c (svc-a)",
		failing: []string{"a", "b", "d"},
		results: []releasecheck.NodeValidationResult{
			storedFailed, stored("b", "skipped", "dbt-model"), storedWarned, stored("d", "failed", "dbt-test")}, warnings: warning}
	withStatus := func(status releasecheck.Status, e ending) ending {
		e.status = status
		return e
	}

	for name, tc := range map[string]struct {
		seed     func(*testing.T, string, release.Topology) (*handlers.Deps, *fakeStore)
		complete handlers.HandleValidationResultInput
		event    string
		want     ending
	}{
		"a release that goes live":   {seedToValidatingNodes, passing, streams.ReleasePromotedV1, withStatus(releasecheck.StatusPromoted, passed)},
		"a release that is rejected": {seedToValidatingNodes, failing, streams.ReleaseRejectedV1, withStatus(releasecheck.StatusRejected, failed)},
		"a release whose candidate schema was not created": {seedToValidatingNodes, noSchema, streams.ReleaseRejectedV1, ending{
			status: releasecheck.StatusRejected, reason: "candidate_schema_not_created", detail: "permission denied", failing: []string{"a", "b", "c", "d"},
			results: []releasecheck.NodeValidationResult{stored("a", "skipped", "dbt-model"), stored("b", "skipped", "dbt-model"),
				stored("c", "skipped", "dbt-model"), stored("d", "skipped", "dbt-test")}}},
		"a fix that passes": {seedToValidatingFixNodes, passing, streams.ReleaseCheckFinishedV1, withStatus(releasecheck.StatusPassed, passed)},
		"a fix that fails":  {seedToValidatingFixNodes, failing, streams.ReleaseCheckFinishedV1, withStatus(releasecheck.StatusFailed, failed)},
	} {
		t.Run(name, func(t *testing.T) {
			var event string
			for _, order := range permutations(len(tc.complete.PerNode) + 1) {
				deps, store := tc.seed(t, "rA", topo)
				var ended bool
				for _, i := range order {
					if i < len(tc.complete.PerNode) {
						own := tc.complete.PerNode[i]
						own.ReleaseID, own.Stage = "rA", "validation"
						require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, own))
					} else {
						complete := tc.complete
						complete.ReleaseID = "rA"
						require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, complete))
						ended = true
					}
					if !ended {
						continue
					}
					r, err := store.GetRelease("rA")
					require.NoError(t, err)
					require.Equal(t, tc.want, ending{r.Status(), r.FailReason(), r.FailDetail(), r.FailingNodes(), r.PerNodeResults(), r.Warnings()},
						"in the order %v, after message %d", order, i)
				}
				told := string(findEntry(t, store, tc.event).Payload)
				if event == "" {
					event = told
				}
				require.JSONEq(t, event, told, "in the order %v", order)
			}
		})
	}
}

// TestHandleValidationResultInput_DecodesEveryNodesResult pins the wire key
// execution-controller tells the nodes' results under, each entry with the fields of the
// node's own message, and that a message of an execution-controller that knows no
// per_node has none.
func TestHandleValidationResultInput_DecodesEveryNodesResult(t *testing.T) {
	var in handlers.HandleValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"complete","release_id":"rA","aggregate_status":"failed","candidate_schema":"_candidate_rA","per_node":[`+
		`{"node_id":"a","status":"ok","duration_ms":2000,"warnings":["a.total: no size"]},`+
		`{"node_id":"b","status":"failed","dbt_log_uri":"s3://logs/b","run_results_uri":"run-results/b.json","attempt_id":"8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21","detail":"b.code: too small"},`+
		`{"node_id":"c","status":"skipped"}]}`), &in))
	assert.Equal(t, []handlers.NodeValidationResultInput{
		{NodeID: "a", Status: "ok", DurationMS: 2000, Warnings: []string{"a.total: no size"}},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/b", RunResultsURI: "run-results/b.json", AttemptID: "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", Detail: "b.code: too small"},
		{NodeID: "c", Status: "skipped"},
	}, in.PerNode)

	var older handlers.HandleValidationResultInput
	require.NoError(t, json.Unmarshal([]byte(`{"kind":"complete","release_id":"rA","aggregate_status":"ok","candidate_schema":"_candidate_rA"}`), &older))
	assert.Empty(t, older.PerNode)
}

// TestHandleValidationResult_UnknownRelease_DropsWithoutPanic guards against a
// stale or duplicate validation.result:v1 (kind=complete) message whose release row no longer
// exists (e.g. it was pruned, or the message was reclaimed from a previous
// consumer for a deleted release). ReleaseRepo.Get returns (nil, nil) for a
// missing release; the handler must ack and drop rather than dereference a nil
// aggregate and crash the consumer on reclaim.
func TestHandleValidationResult_UnknownRelease_DropsWithoutPanic(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "does-not-exist",
		AggregateStatus: "ok",
	})
	require.NoError(t, err, "unknown release must be dropped, not error")

	// Nothing was written: no promotion, no rejection, no outbox rows.
	require.Empty(t, outboxEntries(store))
	assert.Equal(t, "", store.GetLiveRelease().ReleaseID())
}

func TestHandleValidationResult_AllOK_Promotes(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())

	live := store.GetLiveRelease()
	assert.Equal(t, "rA", live.ReleaseID())

	entries := outboxEntries(store)
	require.Len(t, entries, 5) // CompileRequested + ReleaseRequested + ValidationRequested + ReleasePromoted + ReleaseCheckFinished

	third := entries[3]
	assert.Equal(t, streams.ReleasePromotedV1, third.StreamName)
	assert.Equal(t, "promoted", outcomeOf(t, entries[4]))

	// Assert the changed project's production pointer carries the correct values.
	pointer := store.GetProductionPointer("svc-a")
	require.NotNil(t, pointer)
	assert.Equal(t, "rA", pointer.ReleaseID())
	assert.Equal(t, "s3://continuo/tenants/default/projects/svc-a/rA/manifest.json", pointer.ManifestS3Key())
	assert.Equal(t, release.Image{Tag: "sha-a", Digest: testImageDigest}, pointer.Image())
}

// TestHandleValidationResult_AWarningNeverStopsARelease verifies a release whose every
// node passed is promoted, also when each of them has a warning, and that the promoted
// release still holds them.
func TestHandleValidationResult_AWarningNeverStopsARelease(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	for _, id := range []string{"b", "a"} {
		require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
			ReleaseID: "rA", Stage: "validation", NodeID: id, Status: "ok", Warnings: []string{id + ".total: the SQL gives a number with no size"},
		}))
	}

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rA", AggregateStatus: "ok",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
	assert.Empty(t, r.FailingNodes())
	assert.Equal(t, []releasecheck.Warning{
		{NodeID: "a", Message: "a.total: the SQL gives a number with no size"},
		{NodeID: "b", Message: "b.total: the SQL gives a number with no size"},
	}, r.Warnings())
	assert.Equal(t, "rA", store.GetLiveRelease().ReleaseID())
}

// seedToValidatingFix mirrors seedToValidating but seeds a
// fix's release check, so promotion tests can assert a fix's release check stops
// at StatusPassed instead of reaching the live release.
func seedToValidatingFix(t *testing.T, releaseID string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	return seedToValidatingFixNodes(t, releaseID, release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"}},
	})
}

// seedToValidatingFixNodes is seedToValidatingFix for a fix's release check of the
// nodes of topo.
func seedToValidatingFixNodes(t *testing.T, releaseID string, topo release.Topology) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	store.SeedRelease(releasecheck.NewFix(releaseID, "svc-a", release.Image{Tag: "sha-a"}, "", 1, 1, "", release.ManifestKindDbt, deps.Clock.Now()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   releaseID,
		Status:      "ok",
		TopologyRef: putTopology(t, deps, releaseID, topo),
	}))
	return deps, store
}

func TestHandleValidationResult_OK_RecordsTheValidatingStageDuration(t *testing.T) {
	deps, _ := seedToValidating(t, "rValidatingTime")
	seedValidationNodes(t, deps, "rValidatingTime", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})
	spy := &stageSpy{}
	deps.Telemetry = spy
	deps.Clock.(*fakeClock).t = deps.Clock.Now().Add(20 * time.Second)

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rValidatingTime",
		AggregateStatus: "ok",
	}))

	assert.Equal(t, []stageCall{{"validating", true, 20 * time.Second}}, spy.calls)
}

// TestHandleValidationResult_Fix_StopsAtPassed_NeverPromotes drives
// HandleValidationResult with a fix's release check in Validating and an all-ok
// aggregate. The fix's release check must stop at StatusPassed: no
// release.promoted:v1 outbox row, the live release's Upsert never called, and
// Telemetry's ReleasePromoted never called. A control on the identical flow
// with a candidate must still promote, proving the gate is specific to the
// check's kind rather than a general regression.
func TestHandleValidationResult_Fix_StopsAtPassed_NeverPromotes(t *testing.T) {
	t.Run("a fix's release check stops at passed and never promotes", func(t *testing.T) {
		deps, store := seedToValidatingFix(t, "rVerify")
		spy := &spyTelemetry{}
		deps.Telemetry = spy
		seedValidationNodes(t, deps, "rVerify", []handlers.NodeResult{
			{NodeID: "a", Status: "ok"},
			{NodeID: "b", Status: "ok"},
		})

		err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
			ReleaseID:       "rVerify",
			AggregateStatus: "ok",
		})
		require.NoError(t, err)

		r, err := store.GetRelease("rVerify")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPassed, r.Status(),
			"a fix's release check must stop at passed, not promoted")

		entries := outboxEntries(store)
		for _, e := range entries {
			assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName,
				"a fix's release check must never emit release.promoted:v1")
		}

		assert.Equal(t, 0, store.LiveReleaseUpsertCalls(),
			"a fix's release check must never call LiveReleaseRepo.Upsert")
		live := store.GetLiveRelease()
		assert.Equal(t, "", live.ReleaseID(), "the live release must remain untouched by a fix's release check")

		assert.Nil(t, store.GetProductionPointer("svc-a"),
			"a fix's release check must never upsert a production pointer")

		assert.Equal(t, 0, spy.releasePromotedCalls,
			"a fix's release check must never call ReleasePromoted on Telemetry")
	})

	t.Run("control: a candidate on the identical flow still promotes", func(t *testing.T) {
		deps, store := seedToValidating(t, "rCandidateControl")
		seedValidationNodes(t, deps, "rCandidateControl", []handlers.NodeResult{
			{NodeID: "a", Status: "ok"},
			{NodeID: "b", Status: "ok"},
		})

		err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
			ReleaseID:       "rCandidateControl",
			AggregateStatus: "ok",
		})
		require.NoError(t, err)

		r, err := store.GetRelease("rCandidateControl")
		require.NoError(t, err)
		assert.Equal(t, releasecheck.StatusPromoted, r.Status())

		live := store.GetLiveRelease()
		assert.Equal(t, "rCandidateControl", live.ReleaseID())

		entries := outboxEntries(store)
		var sawPromoted bool
		for _, e := range entries {
			if e.StreamName == streams.ReleasePromotedV1 {
				sawPromoted = true
			}
		}
		assert.True(t, sawPromoted, "a candidate release must still emit release.promoted:v1")
	})
}

// TestHandleValidationResult_FixPasses_NoReleaseEvents_FinishedEmitted
// drives a fix's release check straight to passed and asserts the exact
// release_check.finished:v1 payload contract: a fix's pass emits
// neither release.promoted:v1 nor release.rejected:v1, but does emit exactly
// one release_check.finished:v1 whose check_kind, outcome, verifies_release_id,
// round, try and candidate_schema describe this fix's release check.
func TestHandleValidationResult_FixPasses_NoReleaseEvents_FinishedEmitted(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	deps, store := newDeps(now)
	r := releasecheck.NewFix("verify-rel-1-core-r2-t3", "core", release.Image{Tag: "img"}, "rel-1", 2, 3, "", release.ManifestKindDbt, now)
	require.NoError(t, r.TransitionToParsing(now))
	require.NoError(t, r.TransitionToValidating(store.storeTopology(r.ID(), release.Topology{{UniqueID: "model.core.orders", ProjectName: "core"}}), []string{"model.core.orders"}, now))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.orders", Status: "ok"})
	store.SeedRelease(r)

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: r.ID(), AggregateStatus: "ok"}))

	got, _ := store.GetRelease(r.ID())
	assert.Equal(t, releasecheck.StatusPassed, got.Status())
	assert.Equal(t, 0, store.LiveReleaseUpsertCalls(), "a fix's release check never writes the live release")
	assert.Nil(t, store.GetProductionPointer("core"), "a fix's release check never writes a production pointer")
	streamsEmitted := map[string]int{}
	for _, e := range store.entries {
		streamsEmitted[e.StreamName]++
	}
	assert.Equal(t, 0, streamsEmitted[streams.ReleasePromotedV1])
	assert.Equal(t, 0, streamsEmitted[streams.ReleaseRejectedV1])
	assert.Equal(t, 1, streamsEmitted[streams.ReleaseCheckFinishedV1])
	var payload map[string]any
	require.NoError(t, json.Unmarshal(lastEntryOn(store, streams.ReleaseCheckFinishedV1).Payload, &payload))
	assert.Equal(t, "fix", payload["check_kind"])
	assert.Equal(t, "passed", payload["outcome"])
	assert.Equal(t, "rel-1", payload["verifies_release_id"])
	assert.EqualValues(t, 2, payload["round"])
	assert.EqualValues(t, 3, payload["try"])
	assert.Equal(t, handlers.CandidateSchemaFor(r.ID()), payload["candidate_schema"])
}

// TestHandleValidationResult_FixFails_NoReleaseRejected_FinishedEmitted
// is the failure-side counterpart: a fix's validation failure ends
// the check at Failed, stores no rejection payload, emits no
// release.rejected:v1, and emits release_check.finished:v1 with outcome
// "failed".
func TestHandleValidationResult_FixFails_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	deps, store := newDeps(now)
	r := releasecheck.NewFix("verify-rel-1-core-r1-t1", "core", release.Image{Tag: "img"}, "rel-1", 1, 1, "", release.ManifestKindDbt, now)
	require.NoError(t, r.TransitionToParsing(now))
	require.NoError(t, r.TransitionToValidating(store.storeTopology(r.ID(), release.Topology{{UniqueID: "model.core.orders", ProjectName: "core"}}), []string{"model.core.orders"}, now))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.orders", Status: "failed"})
	store.SeedRelease(r)

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: r.ID(), AggregateStatus: "failed"}))

	got, _ := store.GetRelease(r.ID())
	assert.Equal(t, releasecheck.StatusFailed, got.Status())
	assert.Equal(t, []string{"model.core.orders"}, got.FailingNodes())
	assert.Nil(t, got.RejectionPayload(), "a fix's release check stores no rejection payload")
	for _, e := range store.entries {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName, "a fix's failure is not a release rejection")
	}
	assert.Equal(t, "failed", outcomeOf(t, lastEntryOn(store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleValidationResult_CandidatePromoted_EmitsFinishedToo is the
// control: a candidate's promotion still emits release.promoted:v1, and now
// also emits release_check.finished:v1 with outcome "promoted".
func TestHandleValidationResult_CandidatePromoted_EmitsFinishedToo(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	deps, store := newDeps(now)
	r := releasecheck.NewCandidate("rel-1", "core", release.Image{Tag: "img"}, false, false, "org/r", "sha", release.ManifestKindDbt, now)
	require.NoError(t, r.TransitionToParsing(now))
	require.NoError(t, r.TransitionToValidating(store.storeTopology(r.ID(), release.Topology{{UniqueID: "model.core.orders", ProjectName: "core"}}), []string{"model.core.orders"}, now))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.orders", Status: "ok"})
	store.SeedRelease(r)

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: r.ID(), AggregateStatus: "ok"}))

	finished := lastEntryOn(store, streams.ReleaseCheckFinishedV1)
	assert.Equal(t, "promoted", outcomeOf(t, finished))
	assert.NotNil(t, lastEntryOn(store, streams.ReleasePromotedV1))
	var payload map[string]any
	require.NoError(t, json.Unmarshal(finished.Payload, &payload))
	assert.Contains(t, payload, "try", "a candidate carries the try key too")
	assert.Contains(t, payload, "round", "a candidate carries the round key too")
	assert.EqualValues(t, 0, payload["try"], "a candidate proves no try")
	assert.EqualValues(t, 0, payload["round"], "a candidate proves no try, so it names no round")
}

// seedToValidatingPython mirrors seedToValidating but registers the release as
// Kind: "python" for a distinct project, so promotion tests can assert the
// production pointer written for a Python release points at
// odcs-bundle.json rather than manifest.json. A python release has no compile
// leg: AdvanceQueue activates it straight into Parsing, so — unlike
// seedToValidating — there is no HandleCompileResult call here.
func seedToValidatingPython(t *testing.T, releaseID string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	in := validRelease()
	in.Project = "svc-py"
	in.ReleaseID = releaseID
	in.Kind = "python"
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-py", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-py", UpstreamUniqueIDs: []string{"a"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:   releaseID,
		Status:      "ok",
		TopologyRef: putTopology(t, deps, releaseID, topo),
	}))
	return deps, store
}

// TestHandleValidationResult_PythonKind_PromotesWithBundlePointer verifies
// that promoting a Python release upserts a production pointer whose
// ManifestKind is python and whose stored S3 key ends in odcs-bundle.json, not
// manifest.json — the promote-path counterpart to
// TestCanonicalManifestKey_PerKindArtifactName.
func TestHandleValidationResult_PythonKind_PromotesWithBundlePointer(t *testing.T) {
	deps, store := seedToValidatingPython(t, "rPy")
	seedValidationNodes(t, deps, "rPy", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rPy",
		AggregateStatus: "ok",
	})
	require.NoError(t, err)

	pointer := store.GetProductionPointer("svc-py")
	require.NotNil(t, pointer)
	assert.Equal(t, release.ManifestKindPython, pointer.ManifestKind())
	assert.True(t, strings.HasSuffix(pointer.ManifestS3Key(), "/odcs-bundle.json"))
}

func TestHandleValidationResult_AnyFail_Rejects(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/b.log"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "failed",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "validation_failed", r.FailReason())
	assert.Equal(t, []string{"b"}, r.FailingNodes())

	// LiveRelease must remain empty since validation failed.
	live := store.GetLiveRelease()
	assert.Equal(t, "", live.ReleaseID())

	entries := outboxEntries(store)
	require.Len(t, entries, 5) // CompileRequested + ReleaseRequested + ValidationRequested + ReleaseRejected + ReleaseCheckFinished

	third := entries[3]
	assert.Equal(t, streams.ReleaseRejectedV1, third.StreamName)

	// The outbox payload must carry stage="validation" so consumers can distinguish
	// compile-leg rejections from validation-leg rejections.
	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(third.Payload, &topLevel))
	var stage string
	require.NoError(t, json.Unmarshal(topLevel["stage"], &stage))
	assert.Equal(t, "validation", stage)

	assert.Equal(t, "rejected", outcomeOf(t, entries[4]))
}

// TestHandleValidationResult_Fix_Failed_NoReleaseRejected_FinishedEmitted
// verifies that a fix's validation_failed ends the check at
// Failed and emits no release.rejected:v1 at all (a fix's release check failure is
// never a release rejection — Global Constraint). This is the case
// agent-remediation's fix's release check loop hinges on: without it, a failed
// fix's release check would be indistinguishable from a rejected candidate and
// remediation would answer the check meant to verify one with a fresh heal
// trigger, looping forever. The failure travels on release_check.finished:v1
// alone.
func TestHandleValidationResult_Fix_Failed_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	deps, store := seedToValidatingFix(t, "rVerifyReject")
	seedValidationNodes(t, deps, "rVerifyReject", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/b.log"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rVerifyReject",
		AggregateStatus: "failed",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rVerifyReject")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Nil(t, r.RejectionPayload(), "a fix's release check stores no rejection payload")

	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
			"a fix's validation failure must not be reported as a release rejection")
	}
	assert.Equal(t, "failed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// seedToValidatingWithURIs is like seedToValidating but uses a two-node topology
// where the nodes' candidate artifact URIs are derived (one .sql, one .json) so the rejected payload enrichment
// can be verified. Node "b" (svc-a) fails validation; node "a" passes.
func seedToValidatingWithURIs(t *testing.T, releaseID string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	in := validRelease()
	in.ReleaseID = releaseID
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, in))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	// Simulate the compile leg completing (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{},
			NodeType: "dbt-model", OriginalFilePath: "models/a.sql", ImageTag: "sha-a",
			ManifestUniqueID: "model.svc_a.a", ManifestReleaseID: releaseID},
		{UniqueID: "b", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"a"},
			NodeType: "python-node", OriginalFilePath: "python/b.py", ImageTag: "sha-a"},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     releaseID,
		Status:        "ok",
		CodeBundleURI: "s3://continuo/code-bundles/" + releaseID + "/bundle.json",
		TopologyRef:   putTopology(t, deps, releaseID, topo),
	}))
	return deps, store
}

// TestHandleValidationResult_Rejected_CarriesCandidateArtifactURIAndProvenance asserts
// that the release.rejected:v1 outbox payload emitted for a validation failure
// carries:
//   - per_node[*].candidate_artifact_uri  — S3 URI pointer to the candidate artifact for each node
//   - top-level "repo", "commit_sha", and "code_bundle_uri" — provenance fields from the release aggregate
//
// This allows the consumer to fetch the exact artifact that was checked when
// investigating a failure without inlining it into the event.
func TestHandleValidationResult_Rejected_CarriesCandidateArtifactURIAndProvenance(t *testing.T) {
	deps, store := seedToValidatingWithURIs(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/rA/b.log", RunResultsURI: "run-results/rA/b.json"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "failed",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())

	entries := outboxEntries(store)
	require.Len(t, entries, 5) // CompileRequested + ReleaseRequested + ValidationRequested + ReleaseRejected + ReleaseCheckFinished
	rejEntry := entries[3]
	assert.Equal(t, streams.ReleaseRejectedV1, rejEntry.StreamName)

	// Decode top-level payload
	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rejEntry.Payload, &topLevel))

	// Assert top-level provenance fields
	var repo string
	require.NoError(t, json.Unmarshal(topLevel["repo"], &repo))
	assert.Equal(t, "acme/demo", repo, "top-level repo must come from release aggregate")

	var commitSHA string
	require.NoError(t, json.Unmarshal(topLevel["commit_sha"], &commitSHA))
	assert.Equal(t, "deadbeef", commitSHA, "top-level commit_sha must come from release aggregate")

	var codeBundleURI string
	require.NoError(t, json.Unmarshal(topLevel["code_bundle_uri"], &codeBundleURI))
	assert.Equal(t, "s3://continuo/code-bundles/rA/bundle.json", codeBundleURI,
		"top-level code_bundle_uri must come from the release aggregate")

	// Decode per_node and check candidate_artifact_uri per entry
	var perNode []struct {
		NodeID               string `json:"node_id"`
		Status               string `json:"status"`
		DBTLogURI            string `json:"dbt_log_uri,omitempty"`
		RunResultsURI        string `json:"run_results_uri,omitempty"`
		CandidateArtifactURI string `json:"candidate_artifact_uri,omitempty"`
	}
	require.NoError(t, json.Unmarshal(topLevel["per_node"], &perNode))
	require.Len(t, perNode, 2)

	byID := map[string]string{}
	runResultsByID := map[string]string{}
	for _, pn := range perNode {
		byID[pn.NodeID] = pn.CandidateArtifactURI
		runResultsByID[pn.NodeID] = pn.RunResultsURI
	}
	assert.Equal(t, "s3://continuo/tenants/default/projects/svc-a/rA/compiled/model.svc_a.a.sql", byID["a"],
		"ok nodes must also carry candidate_artifact_uri (pointer, not inline content)")
	assert.Equal(t, "s3://continuo/tenants/default/candidate-sql/rA/candidate_b.json", byID["b"],
		"failing node must carry candidate_artifact_uri")
	assert.Equal(t, "run-results/rA/b.json", runResultsByID["b"],
		"failing node must carry run_results_uri through to %s", streams.ReleaseRejectedV1)
}

// TestHandleValidationResult_Rejected_CarriesCandidateNodeTypeAndLocation asserts
// that each per_node entry of a validation rejection carries the candidate
// topology's own node_type, file_path, and project for that node.
//
// These come from the candidate topology rather than the promoted graph because
// a rejected release is never promoted: the promoted topology holds nothing for
// a newly-added node and the PREVIOUS release's path for a node whose candidate
// moved it. node_type additionally lets the remediation agent recognise a python
// node — whose candidate artifact is a JSON validation spec, not SQL — and skip
// it before reading anything.
func TestHandleValidationResult_Rejected_CarriesCandidateNodeTypeAndLocation(t *testing.T) {
	deps, store := seedToValidatingWithURIs(t, "rLoc")
	seedValidationNodes(t, deps, "rLoc", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/rLoc/b.log"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rLoc",
		AggregateStatus: "failed",
	}))

	entries := outboxEntries(store)
	require.Len(t, entries, 5)
	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entries[3].Payload, &topLevel))

	var perNode []struct {
		NodeID   string `json:"node_id"`
		NodeType string `json:"node_type,omitempty"`
		FilePath string `json:"file_path,omitempty"`
		Project  string `json:"project,omitempty"`
	}
	require.NoError(t, json.Unmarshal(topLevel["per_node"], &perNode))
	require.Len(t, perNode, 2)

	byID := map[string]struct{ nodeType, filePath, project string }{}
	for _, pn := range perNode {
		byID[pn.NodeID] = struct{ nodeType, filePath, project string }{pn.NodeType, pn.FilePath, pn.Project}
	}
	assert.Equal(t, "dbt-model", byID["a"].nodeType)
	assert.Equal(t, "models/a.sql", byID["a"].filePath)
	assert.Equal(t, "svc-a", byID["a"].project)
	assert.Equal(t, "python-node", byID["b"].nodeType,
		"a python node's rejection must name its kind so the agent can skip it")
	assert.Equal(t, "python/b.py", byID["b"].filePath)
	assert.Equal(t, "svc-a", byID["b"].project)
}

// TestHandleValidationResult_AggregateStatusFailed_Rejects covers the edge case
// where every reported node passed but the aggregate_status is not "ok".
// Without the audit-trail fix the rejected event would carry an empty
// failing_nodes slice and no signal about why the release was rejected;
// this test guards that the outbox payload preserves aggregate_status so
// operators can diagnose the rejection.
func TestHandleValidationResult_AggregateStatusFailed_Rejects(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "partial_failed",
	})
	require.NoError(t, err)

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "validation_failed", r.FailReason())
	assert.Empty(t, r.FailingNodes(), "no explicitly-failed or missing nodes when only aggregate is bad")

	entries := outboxEntries(store)
	require.Len(t, entries, 5)
	var payload rejectedPayload
	require.NoError(t, json.Unmarshal(entries[3].Payload, &payload))
	assert.Empty(t, payload.FailingNodes)
	assert.Empty(t, payload.MissingNodes)
	assert.Equal(t, "partial_failed", payload.AggregateStatus,
		"aggregate_status must be surfaced so operators can diagnose a rejection with no per-node signal")
}

// TestHandleValidationResult_Promote_StampsChangedAndProvenance verifies that a
// promotion emits release-level provenance (repo, commit_sha, promoted_at) and
// flags exactly the nodes whose content_hash differs from the prior prod: node
// "b" changed (hash differs), node "a" unchanged (hash matches). Node "a" is
// checked because it is "b"'s ancestor, but it must carry changed=false.
func TestHandleValidationResult_Promote_StampsChangedAndProvenance(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	// Prior prod: a@"h", b@"old". Both in svc-a; b depends on a.
	seedProd(t, deps, store, "r0", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", ContentHash: "old", UpstreamUniqueIDs: []string{"a"}},
	}, time.Unix(50, 0).UTC())

	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA", Status: "ok",
	}))

	// Candidate: a unchanged (hash "h"), b changed (hash "new").
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA",
		Status:    "ok",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "a", ProjectName: "svc-a", ContentHash: "h", UpstreamUniqueIDs: []string{}},
			{UniqueID: "b", ProjectName: "svc-a", ContentHash: "new", UpstreamUniqueIDs: []string{"a"}},
		}),
	}))

	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	}))

	entries := outboxEntries(store)
	require.Len(t, entries, 6) // CompileRequested + ReleaseRequested + TableCheckRequested + ValidationRequested + ReleasePromoted + ReleaseCheckFinished
	promotedEntry := entries[4]

	p := promotedEvent(t, promotedEntry)
	assert.Equal(t, "acme/demo", p.Repo)
	assert.Equal(t, "deadbeef", p.CommitSHA)
	assert.Equal(t, time.Unix(100, 0).UTC(), p.PromotedAt.UTC())
	assert.Equal(t, []string{"b"}, p.ChangedNodeIDs, "b changed (hash differs from prior prod); a is unchanged")
}

// TestHandleValidationResult_Promote_TestNeverChangedButKeptInLiveRelease
// verifies that a dbt-test node in the candidate topology is never announced
// in release.promoted:v1's changed_node_ids — catalog only ever draws
// relations, never a test — while the live release's own artifact
// still holds it, so an unchanged test is not re-checked by a future
// release.
func TestHandleValidationResult_Promote_TestNeverChangedButKeptInLiveRelease(t *testing.T) {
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
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "test.p.not_null_a_id.1", Status: "ok"},
	})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rA", AggregateStatus: "ok",
	}))

	p := promotedEvent(t, findEntry(t, store, streams.ReleasePromotedV1))
	assert.Equal(t, []string{"a"}, p.ChangedNodeIDs, "a test is never announced as changed")

	live := store.GetLiveRelease()
	prodTopo, err := deps.Topologies.Load(context.Background(), live.Topology())
	require.NoError(t, err)
	keptIDs := map[string]bool{}
	for _, n := range prodTopo {
		keptIDs[n.UniqueID] = true
	}
	assert.True(t, keptIDs["test.p.not_null_a_id.1"],
		"the live release's artifact keeps the test so an unchanged test is not re-checked next release")
	assert.True(t, keptIDs["a"])
}

// TestHandleValidationResult_Promote_CarriesCandidateSchema verifies that the
// release.promoted:v1 payload includes candidate_schema so the execution-controller's
// release.promoted teardown consumer can drop the schema when present (idempotent
// no-op if validation.completed already cleaned it up).
func TestHandleValidationResult_Promote_CarriesCandidateSchema(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})

	err := handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rA",
		AggregateStatus: "ok",
	})
	require.NoError(t, err)

	promotedEntry := findEntry(t, store, streams.ReleasePromotedV1)

	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(promotedEntry.Payload, &payload))

	var candidateSchema string
	require.NoError(t, json.Unmarshal(payload["candidate_schema"], &candidateSchema))
	assert.Equal(t, "_candidate_rA", candidateSchema,
		"release.promoted:v1 must carry candidate_schema for execution-controller teardown")
}

// TestHandleValidationResult_Rejected_CarriesChangedAncestors verifies that
// each failing node's rejected per_node entry names its transitive candidate
// ancestors whose content changed against production, each with the location
// THIS candidate declares for it. The seeded topology is rewired so "b" depends
// on "a", and the live release is seeded with a stale hash for "a" so it counts as
// changed; "b" then fails validation and must carry "a" — path and project
// included — as its changed_ancestors, while "a" itself (which has no
// ancestors) must carry none.
func TestHandleValidationResult_Rejected_CarriesChangedAncestors(t *testing.T) {
	deps, store := seedToValidatingWithURIs(t, "rAnc")
	// Rewire the seeded candidate topology so b depends on a, and record a
	// live release where a's content differs: a is the changed
	// ancestor of the failing b.
	r, err := store.GetRelease("rAnc")
	require.NoError(t, err)
	topo, err := deps.Topologies.Load(context.Background(), r.CandidateTopologyRef())
	require.NoError(t, err)
	var bHash string
	for i := range topo {
		if topo[i].UniqueID == "b" {
			topo[i].UpstreamUniqueIDs = []string{"a"}
			bHash = topo[i].ContentHash
		}
	}
	rewireValidating(t, store, r, topo, r.ValidationNodeIDs())
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ContentHash: "old-hash-for-a"},
		{UniqueID: "b", ContentHash: bHash},
	}, deps.Clock.Now())
	seedValidationNodes(t, deps, "rAnc", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/rAnc/b.log"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rAnc", AggregateStatus: "failed",
	}))

	rej := findEntry(t, store, streams.ReleaseRejectedV1)
	var payload struct {
		PerNode []struct {
			NodeID           string `json:"node_id"`
			ChangedAncestors []struct {
				NodeID   string `json:"node_id"`
				FilePath string `json:"file_path"`
				Project  string `json:"project"`
				Depth    int    `json:"depth"`
			} `json:"changed_ancestors"`
		} `json:"per_node"`
	}
	require.NoError(t, json.Unmarshal(rej.Payload, &payload))
	byID := map[string][]struct {
		NodeID   string `json:"node_id"`
		FilePath string `json:"file_path"`
		Project  string `json:"project"`
		Depth    int    `json:"depth"`
	}{}
	for _, pn := range payload.PerNode {
		byID[pn.NodeID] = pn.ChangedAncestors
	}
	require.Len(t, byID["b"], 1, "b's changed ancestor is a")
	assert.Equal(t, "a", byID["b"][0].NodeID)
	assert.Equal(t, "models/a.sql", byID["b"][0].FilePath,
		"the ancestor carries the path THIS candidate declares, which is the file a fix must edit")
	assert.Equal(t, "svc-a", byID["b"][0].Project)
	assert.Equal(t, 1, byID["b"][0].Depth, "a is b's direct upstream")
	assert.Empty(t, byID["a"], "a has no changed ancestors")

	// The same ancestors explain the rejection to an operator: a changed and
	// passed, b failed.
	got, err := store.GetRelease("rAnc")
	require.NoError(t, err)
	assert.Equal(t,
		fmt.Sprintf("1 of %d nodes failed validation: b (svc-a); changed upstream of the failing nodes: a (svc-a)",
			len(got.ValidationNodeIDs())),
		got.FailDetail())
}

// rewireValidating replaces the candidate topology and the validation node set
// of a release that is already Validating. The state machine refuses to
// re-transition it, so it rehydrates a new aggregate carrying every persisted
// field and seeds that into the store.
func rewireValidating(t *testing.T, store *fakeStore, r *releasecheck.Check, topo release.Topology, validationNodeIDs []string) {
	t.Helper()
	store.SeedRelease(releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:                r.ID(),
		Kind:              r.Kind(),
		Status:            r.Status(),
		ImageTags:         r.ImageTags(),
		ChangedProject:    r.ChangedProject(),
		CandidateTopology: store.storeTopology(r.ID(), topo),
		ValidationNodeIDs: validationNodeIDs,
		PerNodeResults:    r.PerNodeResults(),
		FailReason:        r.FailReason(),
		FailDetail:        r.FailDetail(),
		FailingNodes:      r.FailingNodes(),
		CreatedAt:         r.CreatedAt(),
		Transitions:       r.Transitions(),
		Bootstrap:         r.IsBootstrap(),
		Repo:              r.Repo(),
		CommitSHA:         r.CommitSHA(),
		CodeBundleURI:     r.CodeBundleURI(),
		ManifestKind:      r.ManifestKind(),
		Round:             r.Round(),
		RejectionPayload:  r.RejectionPayload(),
	}))
}

// TestHandleValidationResult_Promote_EmitsCodeBundleURIAndBootstrap verifies
// that on the normal validation-pass promotion path (HandleValidationResult ->
// promoteToProduction), release.promoted:v1 carries the release's
// code_bundle_uri (persisted at parse time by handleParseOK from
// topology-controller's release.parsed:v1) and bootstrap=false for a
// non-bootstrap release.
func TestHandleValidationResult_Promote_EmitsCodeBundleURIAndBootstrap(t *testing.T) {
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"

	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, validRelease()))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA", Status: "ok",
	}))
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     "rA",
		Status:        "ok",
		CodeBundleURI: "s3://continuo/code-bundles/rA/bundle.json",
		TopologyRef: putTopology(t, deps, "rA", release.Topology{
			{UniqueID: "a", ProjectName: "svc-a", UpstreamUniqueIDs: []string{}},
		}),
	}))
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{{NodeID: "a", Status: "ok"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rA", AggregateStatus: "ok",
	}))

	last := findEntry(t, store, streams.ReleasePromotedV1)
	p := promotedEvent(t, last)
	assert.Equal(t, "s3://continuo/code-bundles/rA/bundle.json", p.CodeBundleURI,
		"release.promoted:v1 must carry code_bundle_uri on the validation-pass path")
	assert.False(t, p.Bootstrap, "non-bootstrap release must carry bootstrap=false")
}

// A later read of the check's topology (after intake verified the artifact) that
// meets a corrupt artifact surfaces ErrTopologyArtifactCorrupt, which the
// bindings dead-letter. The error aborts the handler, so its transaction
// rolls back.
func TestHandleValidationResult_CorruptArtifactOnTheDecisionReadSurfacesTheCorruption(t *testing.T) {
	for _, status := range []string{"ok", "failed"} {
		t.Run(status, func(t *testing.T) {
			deps, store := seedToValidating(t, "rCorrupt")
			r, err := store.GetRelease("rCorrupt")
			require.NoError(t, err)
			store.topologies.failLoad(r.CandidateTopologyRef().URI, fmt.Errorf("%w: tampered", ports.ErrTopologyArtifactCorrupt))

			err = handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
				ReleaseID: "rCorrupt", AggregateStatus: status,
			})
			require.Error(t, err)
			assert.True(t, errors.Is(err, ports.ErrTopologyArtifactCorrupt))
		})
	}
}

// The per-node projection reads the topology to stamp the node type; a corrupt
// artifact there is surfaced the same way.
func TestHandleNodeValidationResult_CorruptArtifactSurfacesTheCorruption(t *testing.T) {
	deps, store := seedToValidating(t, "rNodeCorrupt")
	r, err := store.GetRelease("rNodeCorrupt")
	require.NoError(t, err)
	store.topologies.failLoad(r.CandidateTopologyRef().URI, fmt.Errorf("%w: tampered", ports.ErrTopologyArtifactCorrupt))

	err = handlers.HandleNodeValidationResult(context.Background(), deps, handlers.NodeValidationResultInput{
		ReleaseID: "rNodeCorrupt", Stage: "validation", NodeID: "a", Status: "ok",
	})
	require.Error(t, err)
	assert.True(t, errors.Is(err, ports.ErrTopologyArtifactCorrupt))
}

func nodeIDs(topo release.Topology) []string {
	ids := make([]string, len(topo))
	for i, n := range topo {
		ids[i] = n.UniqueID
	}
	return ids
}

// TestPromoteToProduction_LiveReleaseTakesTheArtifactTopology pins that a
// promotion writes the live release from the check's artifact — dbt-test nodes
// included, so an unchanged test is not re-checked next release — and
// announces on release.promoted:v1 the artifact's reference together with the
// non-test nodes that changed against the previous prod.
func TestPromoteToProduction_LiveReleaseTakesTheArtifactTopology(t *testing.T) {
	deps, store := seedToParsing(t, "rArt", map[string]string{"svc-a": "sha-a"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h_a"},
	}, time.Unix(50, 0).UTC())
	topo := release.Topology{
		{UniqueID: "a", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h_a", ImageTag: "sha-a", UpstreamUniqueIDs: []string{}},
		{UniqueID: "b", ProjectName: "svc-a", NodeType: "dbt-model", ContentHash: "h_b", ImageTag: "sha-a", UpstreamUniqueIDs: []string{"a"}},
		{UniqueID: "test.b", ProjectName: "svc-a", NodeType: "dbt-test", ImageTag: "sha-a", UpstreamUniqueIDs: []string{"b"}},
	}
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rArt", Status: "ok", TopologyRef: putTopology(t, deps, "rArt", topo),
	}))
	r, err := store.GetRelease("rArt")
	require.NoError(t, err)
	results := make([]handlers.NodeResult, 0, len(r.ValidationNodeIDs()))
	for _, id := range r.ValidationNodeIDs() {
		results = append(results, handlers.NodeResult{NodeID: id, Status: "ok"})
	}
	seedValidationNodes(t, deps, "rArt", results)
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rArt", AggregateStatus: "ok",
	}))

	live := store.GetLiveRelease()
	assert.Equal(t, "rArt", live.ReleaseID())
	prodTopo, err := deps.Topologies.Load(context.Background(), live.Topology())
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"a", "b", "test.b"}, nodeIDs(prodTopo), "the live release's artifact keeps the test node")

	p := promotedEvent(t, findEntry(t, store, streams.ReleasePromotedV1))
	assert.Equal(t, live.Topology().URI, p.TopologyURI)
	assert.Equal(t, []string{"b"}, p.ChangedNodeIDs, "no test node is announced; b is new against prod")
}

// An object store that is unreachable at promotion time leaves everything as
// it was: the handler returns the outage (the consumer pauses and redelivers
// the decision) and neither the live release nor the check moves.
func TestHandleValidationResult_UnreachableArtifactStoreAtPromotionChangesNothing(t *testing.T) {
	deps, store := seedToValidating(t, "rDown")
	seedValidationNodes(t, deps, "rDown", []handlers.NodeResult{{NodeID: "a", Status: "ok"}, {NodeID: "b", Status: "ok"}})
	r, err := store.GetRelease("rDown")
	require.NoError(t, err)
	store.topologies.failLoad(r.CandidateTopologyRef().URI, storeOutage{})

	err = handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: "rDown", AggregateStatus: "ok"})
	require.Error(t, err)
	var status interface{ HTTPStatusCode() int }
	assert.True(t, errors.As(err, &status), "the outage keeps its status code, so the consumer pauses")
	assert.Equal(t, 0, store.LiveReleaseUpsertCalls())
	got, err := store.GetRelease("rDown")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusValidating, got.Status())
	for _, e := range outboxEntries(store) {
		assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName)
	}
}

// A corrupt artifact at promotion time is reported as corrupt, which the
// validation.result binding dead-letters (permanentOnCorruptTopology);
// the live release does not move.
func TestHandleValidationResult_CorruptArtifactAtPromotionIsReportedCorrupt(t *testing.T) {
	deps, store := seedToValidating(t, "rBad")
	seedValidationNodes(t, deps, "rBad", []handlers.NodeResult{{NodeID: "a", Status: "ok"}, {NodeID: "b", Status: "ok"}})
	r, err := store.GetRelease("rBad")
	require.NoError(t, err)
	store.topologies.failLoad(r.CandidateTopologyRef().URI, fmt.Errorf("%w: tampered", ports.ErrTopologyArtifactCorrupt))

	err = handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{ReleaseID: "rBad", AggregateStatus: "ok"})
	assert.ErrorIs(t, err, ports.ErrTopologyArtifactCorrupt)
	assert.Equal(t, 0, store.LiveReleaseUpsertCalls())
}

// Promotion moves the live release to the check's own candidate artifact and takes
// the next promotion seq.
func TestHandleValidationResult_Promote_PointsLiveReleaseAtTheCandidateArtifact(t *testing.T) {
	deps, store := seedToValidating(t, "rA")
	seedValidationNodes(t, deps, "rA", []handlers.NodeResult{
		{NodeID: "a", Status: "ok"},
		{NodeID: "b", Status: "ok"},
	})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rA", AggregateStatus: "ok",
	}))

	r, err := store.GetRelease("rA")
	require.NoError(t, err)
	live := store.GetLiveRelease()
	assert.Equal(t, "rA", live.ReleaseID())
	assert.Equal(t, r.CandidateTopologyRef(), live.Topology())
	assert.Equal(t, int64(1), live.PromotionSeq())
	assert.Equal(t, int64(1), store.LastPromotionSeq())
}

// seedToValidatingAgainstProd advances a candidate of project "core" to
// Validating while the live release holds prod. A candidate node whose
// content_hash matches prod's is an unchanged upstream, which the validation
// leg builds empty from its production table; every other node is built from
// its own candidate code.
func seedToValidatingAgainstProd(t *testing.T, releaseID string, prod, candidate release.Topology) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := seedToParsing(t, releaseID, map[string]string{"core": "sha-core"})
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: releaseID, Status: "ok", TopologyRef: putTopology(t, deps, releaseID, candidate),
	}))
	r, err := store.GetRelease(releaseID)
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusValidating, r.Status())
	return deps, store
}

// fromProdUpstreamTopologies is a release that changes only analytics.s, which
// reads analytics.b, unchanged since production. extra nodes are added to the
// candidate as they are given.
func fromProdUpstreamTopologies(extra ...release.Node) (prod, candidate release.Topology) {
	b := release.Node{UniqueID: "analytics.b", ProjectName: "core", NodeType: "dbt-model",
		SchemaName: "analytics", TableName: "b", OriginalFilePath: "models/b.sql", ContentHash: "hash-b"}
	s := release.Node{UniqueID: "analytics.s", ProjectName: "core", NodeType: "dbt-model",
		SchemaName: "analytics", TableName: "s", OriginalFilePath: "models/s.sql", ContentHash: "hash-s-NEW",
		UpstreamUniqueIDs: []string{"analytics.b"}}
	oldS := s
	oldS.ContentHash = "hash-s-OLD"
	return release.Topology{b, oldS}, append(release.Topology{b, s}, extra...)
}

// rejectedValidationPayload is the part of a validation rejection these tests
// read, with each per-node entry's validation op.
type rejectedValidationPayload struct {
	Stage        string   `json:"stage"`
	Reason       string   `json:"reason"`
	FailingNodes []string `json:"failing_nodes"`
	PerNode      []struct {
		NodeID       string                 `json:"node_id"`
		Status       string                 `json:"status"`
		ValidationOp pkg_model.ValidationOp `json:"validation_op"`
	} `json:"per_node"`
}

func decodeRejectedValidation(t *testing.T, store *fakeStore) (rejectedValidationPayload, map[string]pkg_model.ValidationOp) {
	t.Helper()
	var p rejectedValidationPayload
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ReleaseRejectedV1).Payload, &p))
	ops := make(map[string]pkg_model.ValidationOp, len(p.PerNode))
	for _, n := range p.PerNode {
		ops[n.NodeID] = n.ValidationOp
	}
	return p, ops
}

// A release changes only analytics.s, which reads the unchanged analytics.b.
// Validation builds b from its production table, the build fails and s is skipped. No
// change to the release's code can make that build succeed, so the release is
// rejected for that build, names b and tells the operator to run it.
func TestHandleValidationResult_OnlyBuiltFromProdFailed_RejectsUpstreamBuildFromProdFailed(t *testing.T) {
	prod, candidate := fromProdUpstreamTopologies()
	deps, store := seedToValidatingAgainstProd(t, "rFromProd", prod, candidate)
	seedValidationNodes(t, deps, "rFromProd", []handlers.NodeResult{
		{NodeID: "analytics.b", Status: "failed", DBTLogURI: "s3://logs/rFromProd/b.log"},
		{NodeID: "analytics.s", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rFromProd", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rFromProd")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonUpstreamBuildFromProdFailed), r.FailReason())
	assert.Equal(t, []string{"analytics.b"}, r.FailingNodes())
	assert.Equal(t, release.SummarizeBuildFromProdFailure([]string{"analytics.b"}), r.FailDetail())
	assert.Equal(t, "Could not build analytics.b from its production table. Run it, then release again.", r.FailDetail())

	p, ops := decodeRejectedValidation(t, store)
	assert.Equal(t, "validation", p.Stage)
	assert.Equal(t, "upstream_build_from_prod_failed", p.Reason)
	assert.Equal(t, []string{"analytics.b"}, p.FailingNodes)
	assert.Equal(t, pkg_model.ValidationOpBuildFromProd, ops["analytics.b"], "b was built from production")
	assert.Equal(t, pkg_model.ValidationOpBuildFromSQL, ops["analytics.s"], "s was built from its own code")
	assert.JSONEq(t, string(findEntry(t, store, streams.ReleaseRejectedV1).Payload), string(r.RejectionPayload()),
		"the rejection payload stored on the release must match the one emitted on %s", streams.ReleaseRejectedV1)
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// A changed node that fails on its own code is still a validation failure when
// a node built from production fails too: the release is rejected validation_failed for the
// changed node, which remediation can fix, and the node built from production is left out of
// the failing nodes and named in the detail instead.
func TestHandleValidationResult_MixedFailure_RejectsValidationFailedAndNamesNodesBuiltFromProd(t *testing.T) {
	prod, candidate := fromProdUpstreamTopologies()
	deps, store := seedToValidatingAgainstProd(t, "rMixed", prod, candidate)
	seedValidationNodes(t, deps, "rMixed", []handlers.NodeResult{
		{NodeID: "analytics.b", Status: "failed"},
		{NodeID: "analytics.s", Status: "failed"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rMixed", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rMixed")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonValidationFailed), r.FailReason())
	assert.Equal(t, []string{"analytics.s"}, r.FailingNodes())
	assert.True(t, strings.HasSuffix(r.FailDetail(), release.SummarizeBuildFromProdFailure([]string{"analytics.b"})),
		"the detail names the node built from production: %q", r.FailDetail())
	assert.Equal(t,
		"2 of 2 nodes failed validation: analytics.b (core) and analytics.s (core). "+
			"Could not build analytics.b from its production table. Run it, then release again.",
		r.FailDetail())

	p, ops := decodeRejectedValidation(t, store)
	assert.Equal(t, "validation_failed", p.Reason)
	assert.Equal(t, []string{"analytics.s"}, p.FailingNodes)
	assert.Equal(t, pkg_model.ValidationOpBuildFromProd, ops["analytics.b"])
	assert.Equal(t, pkg_model.ValidationOpBuildFromSQL, ops["analytics.s"])
}

// A node skipped below a changed node that failed stays among the failing
// nodes, as in any validation rejection: a fix's release check of a later fix reads
// the failing nodes and must not take a skipped node for a validated one. Only
// the node built from production leaves the list.
func TestHandleValidationResult_MixedFailure_KeepsSkippedNodesFailing(t *testing.T) {
	prod, candidate := fromProdUpstreamTopologies(release.Node{
		UniqueID: "analytics.t", ProjectName: "core", NodeType: "dbt-model", SchemaName: "analytics", TableName: "t",
		OriginalFilePath: "models/t.sql", ContentHash: "hash-t", UpstreamUniqueIDs: []string{"analytics.s"},
	})
	deps, store := seedToValidatingAgainstProd(t, "rMixedSkip", prod, candidate)
	seedValidationNodes(t, deps, "rMixedSkip", []handlers.NodeResult{
		{NodeID: "analytics.b", Status: "failed"},
		{NodeID: "analytics.s", Status: "failed"},
		{NodeID: "analytics.t", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rMixedSkip", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rMixedSkip")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonValidationFailed), r.FailReason())
	assert.Equal(t, []string{"analytics.s", "analytics.t"}, r.FailingNodes())

	_, ops := decodeRejectedValidation(t, store)
	assert.Equal(t, map[string]pkg_model.ValidationOp{
		"analytics.b": pkg_model.ValidationOpBuildFromProd,
		"analytics.s": pkg_model.ValidationOpBuildFromSQL,
		"analytics.t": pkg_model.ValidationOpBuildFromSQL,
	}, ops, "every per-node entry names how validation prepared its node")
}

// A node built from production that passed is no build-from-production failure: a release whose only non-ok
// node was skipped is rejected validation_failed exactly as before.
func TestHandleValidationResult_OnlySkippedNodes_RejectsValidationFailed(t *testing.T) {
	prod, candidate := fromProdUpstreamTopologies()
	deps, store := seedToValidatingAgainstProd(t, "rSkipOnly", prod, candidate)
	seedValidationNodes(t, deps, "rSkipOnly", []handlers.NodeResult{
		{NodeID: "analytics.b", Status: "ok"},
		{NodeID: "analytics.s", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rSkipOnly", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rSkipOnly")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonValidationFailed), r.FailReason())
	assert.Equal(t, []string{"analytics.s"}, r.FailingNodes())
	assert.NotContains(t, r.FailDetail(), "Could not build")
}

// A release whose changed node also reads a new seed goes through the
// seed-build leg, which builds the seed with no rows; the seed stays in the
// validation set as its seed check (check_seed). This pins that the set keeps
// it, and that a failed build from production beside a passing seed check is
// still rejected upstream_build_from_prod_failed. The test that fails when the
// validation-result leg reads the wrong set is
// TestHandleValidationResult_Fix_AFailedContextRebuildIsBuilt.
func TestHandleValidationResult_ABuiltSeedStaysInTheValidationSetAsItsCheck(t *testing.T) {
	prod, candidate := fromProdUpstreamTopologies(release.Node{
		UniqueID: "seed.core.fx", ProjectName: "core", NodeType: "dbt-seed", SchemaName: "analytics", TableName: "fx",
		OriginalFilePath: "seeds/fx.csv", ContentHash: "hash-fx",
	})
	for i := range candidate {
		if candidate[i].UniqueID == "analytics.s" {
			candidate[i].UpstreamUniqueIDs = []string{"analytics.b", "seed.core.fx"}
		}
	}
	deps, store := seedToParsing(t, "rSeedFromProd", map[string]string{"core": "sha-core"})
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rSeedFromProd", Status: "ok", TopologyRef: putTopology(t, deps, "rSeedFromProd", candidate),
	}))
	require.NoError(t, handlers.HandleSeedBuildResult(context.Background(), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rSeedFromProd", Status: "ok",
		PerNode: []handlers.NodeResult{{NodeID: "seed.core.fx", Status: "ok"}},
	}))
	r, err := store.GetRelease("rSeedFromProd")
	require.NoError(t, err)
	require.Equal(t, []string{"analytics.b", "analytics.s", "seed.core.fx"}, r.ValidationNodeIDs(),
		"the built seed is checked in the validation leg")

	seedValidationNodes(t, deps, "rSeedFromProd", []handlers.NodeResult{
		{NodeID: "seed.core.fx", Status: "ok"},
		{NodeID: "analytics.b", Status: "failed"},
		{NodeID: "analytics.s", Status: "skipped"},
	})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rSeedFromProd", AggregateStatus: "failed",
	}))

	r, err = store.GetRelease("rSeedFromProd")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonUpstreamBuildFromProdFailed), r.FailReason())
	assert.Equal(t, []string{"analytics.b"}, r.FailingNodes())
	_, ops := decodeRejectedValidation(t, store)
	assert.Equal(t, map[string]pkg_model.ValidationOp{
		"analytics.b":  pkg_model.ValidationOpBuildFromProd,
		"analytics.s":  pkg_model.ValidationOpBuildFromSQL,
		"seed.core.fx": pkg_model.ValidationOpCheckSeed,
	}, ops)
}

// contextRebuildFix seeds a fix's release check of service-3 and
// advances it to Validating. The rejected release it verifies changed the
// shared ancestor A, which validated ok, and broke A's readers B and C. The
// fix repairs B, which also reads the unchanged upstream U. So B is the
// fix's scope, A is rebuilt from the candidate for context as B's ancestor, U
// is built from production, and C, still broken and left to its own check, is
// not validated.
func contextRebuildFix(t *testing.T, id string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	const (
		a = "svc2.shared_ancestor"
		b = "svc3.fixed_consumer"
		c = "svc4.sibling_consumer"
	)
	deps, store := newDeps(time.Unix(100, 0).UTC())
	deps.Bucket = "continuo"
	u := release.Node{UniqueID: verifyUID, ProjectName: "shared", NodeType: "dbt-model", ContentHash: "h_u"}
	node := func(id, project, hash string, upstreams ...string) release.Node {
		return release.Node{UniqueID: id, ProjectName: project, NodeType: "dbt-model", ContentHash: hash, UpstreamUniqueIDs: upstreams}
	}
	prod := release.Topology{u, node(a, "service-2", "a_old"), node(b, "service-3", "b_old", a, verifyUID), node(c, "service-4", "c_old", a)}
	rejected := release.Topology{u, node(a, "service-2", "a_new"), node(b, "service-3", "b_old", a, verifyUID), node(c, "service-4", "c_broken", a)}
	parsed := release.Topology{u, node(a, "service-2", "a_new"), node(b, "service-3", "b_fixed", a, verifyUID), node(c, "service-4", "c_broken", a)}

	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	seedRejectedOriginal(store, "orig-"+id, "service-2", rejected, []string{b, c})
	seedReleaseInParsing(store, id, "service-3", true, "orig-"+id)
	require.NoError(t, parseHoldingEveryTable(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: id, Status: "ok", TopologyRef: putTopology(t, deps, id, parsed),
	}))
	r, err := store.GetRelease(id)
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusValidating, r.Status())
	require.Equal(t, []string{verifyUID, a, b}, r.ValidationNodeIDs())
	return deps, store
}

// A fix's release check rebuilds the shared ancestor A from the candidate for
// context, so a failure of A is a failure of the release's code, not of a
// build from production: the check fails validation_failed with A among its failing nodes. This
// is the one path where the validation-result leg's choice of validation set
// changes the outcome: were A's context rebuild dropped, A would count as a
// failed build from production and the check would fail upstream_build_from_prod_failed.
func TestHandleValidationResult_Fix_AFailedContextRebuildIsBuilt(t *testing.T) {
	deps, store := contextRebuildFix(t, "verify-ctx")
	seedValidationNodes(t, deps, "verify-ctx", []handlers.NodeResult{
		{NodeID: verifyUID, Status: "ok"},
		{NodeID: "svc2.shared_ancestor", Status: "failed"},
		{NodeID: "svc3.fixed_consumer", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "verify-ctx", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("verify-ctx")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonValidationFailed), r.FailReason())
	assert.Equal(t, []string{"svc2.shared_ancestor", "svc3.fixed_consumer"}, r.FailingNodes(),
		"the context rebuild failed on its own code and the fix below it was skipped")
	assert.NotContains(t, r.FailDetail(), "Could not build")
}

// A fix's release check whose only failure is the build of an unchanged upstream from production
// fails upstream_build_from_prod_failed, as a candidate is rejected, and names that node.
// This is accepted because a fix's release check emits no release.rejected, so
// nothing acts on the reason, and the text, which agent-remediation only
// shows, is true: the node could not be built from its production table.
func TestHandleValidationResult_Fix_OnlyBuiltFromProdFailed_FailsUpstreamBuildFromProdFailed(t *testing.T) {
	deps, store := contextRebuildFix(t, "verify-from-prod")
	seedValidationNodes(t, deps, "verify-from-prod", []handlers.NodeResult{
		{NodeID: verifyUID, Status: "failed"},
		{NodeID: "svc2.shared_ancestor", Status: "ok"},
		{NodeID: "svc3.fixed_consumer", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "verify-from-prod", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("verify-from-prod")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonUpstreamBuildFromProdFailed), r.FailReason())
	assert.Equal(t, []string{verifyUID}, r.FailingNodes())
	assert.Equal(t, release.SummarizeBuildFromProdFailure([]string{verifyUID}), r.FailDetail())
	assert.Nil(t, lastEntryOn(store, streams.ReleaseRejectedV1), "a fix's release check emits no release.rejected")
	assert.Equal(t, "failed", outcomeOf(t, lastEntryOn(store, streams.ReleaseCheckFinishedV1)))
}

// The parse leg names each validation node's op in validation.requested, and
// the validation-result leg names it again in the rejection's per_node. The
// two legs derive it separately, so the rejection of every node must carry the
// op its validation request named. The release builds b from production, builds s and t from
// SQL (t is unchanged but below s), builds the python node py from its
// columns, and bind-checks the test tst.
func TestHandleValidationResult_RejectionNamesTheOpTheValidationRequestNamed(t *testing.T) {
	below := func(id, nodeType, hash string) release.Node {
		return release.Node{UniqueID: id, ProjectName: "core", NodeType: nodeType, SchemaName: "analytics",
			TableName: strings.TrimPrefix(id, "analytics."), ContentHash: hash, UpstreamUniqueIDs: []string{"analytics.s"}}
	}
	unchanged := below("analytics.t", "dbt-model", "hash-t")
	prod, candidate := fromProdUpstreamTopologies(unchanged,
		below("analytics.py", string(pkg_model.NodeTypePythonNode), "hash-py"),
		below("analytics.tst", string(pkg_model.NodeTypeDbtTest), "hash-tst"))
	prod = append(prod, unchanged)
	deps, store := seedToValidatingAgainstProd(t, "rOps", prod, candidate)

	var requested struct {
		Nodes []struct {
			UniqueID     string                 `json:"unique_id"`
			ValidationOp pkg_model.ValidationOp `json:"validation_op"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(findEntry(t, store, streams.ValidationRequestedV1).Payload, &requested))
	requestedOps := make(map[string]pkg_model.ValidationOp, len(requested.Nodes))
	for _, n := range requested.Nodes {
		requestedOps[n.UniqueID] = n.ValidationOp
	}
	require.Equal(t, map[string]pkg_model.ValidationOp{
		"analytics.b":   pkg_model.ValidationOpBuildFromProd,
		"analytics.s":   pkg_model.ValidationOpBuildFromSQL,
		"analytics.t":   pkg_model.ValidationOpBuildFromSQL,
		"analytics.py":  pkg_model.ValidationOpBuildFromColumns,
		"analytics.tst": pkg_model.ValidationOpCheckBinds,
	}, requestedOps, "the fixture requests every validation op")

	seedValidationNodes(t, deps, "rOps", []handlers.NodeResult{
		{NodeID: "analytics.b", Status: "ok"},
		{NodeID: "analytics.py", Status: "skipped"},
		{NodeID: "analytics.s", Status: "failed"},
		{NodeID: "analytics.t", Status: "skipped"},
		{NodeID: "analytics.tst", Status: "skipped"},
	})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rOps", AggregateStatus: "failed",
	}))

	_, rejectedOps := decodeRejectedValidation(t, store)
	assert.Equal(t, requestedOps, rejectedOps)
}
