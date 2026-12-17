package handlers_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- helpers for seed-build result tests ---

// newTestDeps returns a Deps and fakeStore wired for seed-build result tests.
func newTestDeps(t *testing.T) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newDeps(time.Unix(200, 0).UTC())
	deps.Bucket = "continuo"
	return deps, store
}

// ctx returns a background context for test calls.
func ctx(t *testing.T) context.Context {
	t.Helper()
	return context.Background()
}

// topoSeedPlusModel returns a topology with one new dbt-seed and one model that
// depends on it. Both are treated as new (no prod snapshot → both are in the
// changed-closure).
func topoSeedPlusModel() release.Topology {
	return release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "fx", ImageTag: "sha-fin"},
		{UniqueID: "model.fin.report", ProjectName: "svc-fin", NodeType: "dbt-model",
			SchemaName: "schema_fin", TableName: "report", ImageTag: "sha-fin",
			UpstreamUniqueIDs: []string{"seed.core.fx"}},
	}
}

// topoSeedOnly returns a topology with a single new dbt-seed and no downstream
// models — used to exercise the empty-after-exclusion promote edge case.
func topoSeedOnly() release.Topology {
	return release.Topology{
		{UniqueID: "seed.core.fx", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "fx", ImageTag: "sha-fin"},
	}
}

// putSeedBuildingRelease advances a release through ReceiveCandidate →
// AdvanceQueue → HandleCompileResult(ok) → HandleParsedManifest (which must
// emit seed.build.requested, transitioning the release to SeedBuilding) and
// stores it in the fakeStore. The topology must contain at least one dbt-seed
// (new, no prod snapshot) so HandleParsedManifest routes to the seed-build leg.
func putSeedBuildingRelease(t *testing.T, store *fakeStore, deps *handlers.Deps, releaseID string, topo release.Topology) {
	t.Helper()

	in := validRelease()
	in.Project = "svc-fin"
	in.ReleaseID = releaseID
	in.ImageTag = "sha-fin"
	in.CommitSHA = "cafebabe"
	require.NoError(t, handlers.ReceiveCandidate(ctx(t), deps, in))
	require.NoError(t, handlers.AdvanceQueue(ctx(t), deps))

	// Simulate the compile leg completing successfully (Compiling → Parsing).
	require.NoError(t, handlers.HandleCompileResult(ctx(t), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "ok",
	}))

	require.NoError(t, parseHoldingEveryTable(ctx(t), deps, handlers.HandleParsedManifestInput{
		ReleaseID:     releaseID,
		Status:        "ok",
		CodeBundleURI: "s3://continuo/code-bundles/" + releaseID + "/bundle.json",
		TopologyRef:   putTopology(t, deps, releaseID, topo),
	}))

	r, err := store.GetRelease(releaseID)
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusSeedBuilding, r.Status(),
		"topology must have a new dbt-seed for putSeedBuildingRelease to leave release in SeedBuilding")
}

// mustGetRelease fetches a release from the fakeStore or fails the test.
func mustGetRelease(t *testing.T, store *fakeStore, releaseID string) *releasecheck.Check {
	t.Helper()
	r, err := store.GetRelease(releaseID)
	require.NoError(t, err)
	require.NotNil(t, r)
	return r
}

// lastOutbox returns the most-recently written outbox entry, failing if empty.
func lastOutbox(t *testing.T, store *fakeStore) *pkgoutbox.Entry {
	t.Helper()
	entries := store.OutboxEntries()
	require.NotEmpty(t, entries, "outbox must not be empty")
	return entries[len(entries)-1]
}

// outboxCount returns the number of outbox entries written so far.
func outboxCount(t *testing.T, store *fakeStore) int {
	t.Helper()
	return len(store.OutboxEntries())
}

// decodeValidationNodes decodes the "nodes" array from a
// validation.requested:v1 outbox payload entry directly from the entry bytes.
func decodeValidationNodes(t *testing.T, entry *pkgoutbox.Entry) []map[string]any {
	t.Helper()
	var payload struct {
		Nodes []map[string]any `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	return payload.Nodes
}

// nodeUniqueIDs extracts unique_id values from a decoded nodes slice.
func nodeUniqueIDs(nodes []map[string]any) []string {
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if id, ok := n["unique_id"].(string); ok {
			ids = append(ids, id)
		}
	}
	return ids
}

// --- tests ---

// compiledHere marks every dbt node of topo as read from the manifest the
// release check's own compile wrote (releaseID), as the parse sets it for the
// nodes of the project the check compiles, giving each a manifest id.
func compiledHere(topo release.Topology, releaseID string) release.Topology {
	out := make(release.Topology, len(topo))
	for i, n := range topo {
		n.ManifestUniqueID = n.UniqueID
		n.ManifestReleaseID = releaseID
		out[i] = n
	}
	return out
}

// nodeByID returns the node of a decoded validation request named id.
func nodeByID(t *testing.T, nodes []map[string]any, id string) map[string]any {
	t.Helper()
	for _, n := range nodes {
		if n["unique_id"] == id {
			return n
		}
	}
	require.Failf(t, "node not in the validation request", "%s", id)
	return nil
}

// A seed the seed-build leg built stays in the validation leg as its seed
// check (check_seed): its Job confirms the candidate table holds no row and
// checks the seed's values against their types, reading the seed check file
// the check's compile copied, and the nodes below the seed wait for it.
func TestHandleSeedBuildResult_OKKeepsEachBuiltSeedInTheValidationLegAsItsSeedCheck(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-ok"
	putSeedBuildingRelease(t, store, deps, releaseID, compiledHere(topoSeedPlusModel(), releaseID))

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())

	entry := lastOutbox(t, store)
	assert.Equal(t, streams.ValidationRequestedV1, entry.StreamName)
	nodes := decodeValidationNodes(t, entry)
	assert.ElementsMatch(t, []string{"seed.core.fx", "model.fin.report"}, nodeUniqueIDs(nodes))

	seed := nodeByID(t, nodes, "seed.core.fx")
	assert.Equal(t, "check_seed", seed["validation_op"])
	assert.Equal(t, "s3://continuo/tenants/default/seed-checks/rel-seed-ok/svc-fin/seed.core.fx.json", seed["candidate_artifact_uri"])
	assert.Empty(t, seed["upstream_node_ids"])

	model := nodeByID(t, nodes, "model.fin.report")
	assert.Equal(t, "build_from_sql", model["validation_op"])
	assert.Equal(t, []any{"seed.core.fx"}, model["upstream_node_ids"], "the model below the seed waits for its check")
}

// A seed whose manifest another release's compile wrote (a seed of another
// project, built because production lacks its table) has no seed check file
// in this check: its check confirms only that its table holds no row.
func TestHandleSeedBuildResult_ASeedThisChecksCompileDidNotCopyIsCheckedForRowsOnly(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-elsewhere"
	putSeedBuildingRelease(t, store, deps, releaseID, compiledHere(topoSeedPlusModel(), "rel-live-finance"))

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	seed := nodeByID(t, decodeValidationNodes(t, lastOutbox(t, store)), "seed.core.fx")
	assert.Equal(t, "check_seed", seed["validation_op"])
	assert.Equal(t, "", seed["candidate_artifact_uri"])
}

func TestHandleSeedBuildResult_OKValidationPayloadCarriesExpectedFields(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-fields"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	entry := lastOutbox(t, store)
	assert.Equal(t, streams.ValidationRequestedV1, entry.StreamName)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	assert.Equal(t, releaseID, payload["release_id"])
	assert.Equal(t, "validation", payload["mode"])

	// node_ids_in_order holds the seed's check and the model.
	rawIDs, ok := payload["node_ids_in_order"].([]any)
	require.True(t, ok, "node_ids_in_order must be an array")
	var idsInOrder []string
	for _, v := range rawIDs {
		if s, ok := v.(string); ok {
			idsInOrder = append(idsInOrder, s)
		}
	}
	assert.Contains(t, idsInOrder, "model.fin.report")
	assert.Contains(t, idsInOrder, "seed.core.fx")
}

func TestHandleSeedBuildResult_KeepsEachNodesDuration(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-duration"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
		PerNode: []handlers.NodeResult{{NodeID: "seed.core.fx", Status: "ok", AttemptID: "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", DurationMS: 1500}},
	}))

	var seedBuild []releasecheck.NodeValidationResult
	for _, n := range mustGetRelease(t, store, releaseID).PerNodeResults() {
		if n.Stage == "seed_build" {
			seedBuild = append(seedBuild, n)
		}
	}
	require.Len(t, seedBuild, 1)
	assert.Equal(t, "seed.core.fx", seedBuild[0].NodeID)
	assert.Equal(t, int64(1500), seedBuild[0].DurationMS)
	assert.Equal(t, "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", seedBuild[0].AttemptID, "the attempt whose log the customer's bucket holds")
}

func TestHandleSeedBuildResult_FailedRejects(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-fail"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "csv parse",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "seed_build_failed", r.FailReason())
	e := findEntry(t, store, streams.ReleaseRejectedV1)
	assert.JSONEq(t, string(e.Payload), string(r.RejectionPayload()),
		"the rejection payload stored on the release must match the one emitted on release.rejected:v1")
	var payload map[string]any
	require.NoError(t, json.Unmarshal(e.Payload, &payload))
	_, hasErrorClass := payload["error_class"]
	assert.False(t, hasErrorClass, "error_class has no reader and must not be emitted")
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

func TestHandleSeedBuildResult_Failed_RecordsTheSeedBuildingStageDuration(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-time"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())
	spy := &stageSpy{}
	deps.Telemetry = spy
	deps.Clock.(*fakeClock).t = deps.Clock.Now().Add(45 * time.Second)

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "csv parse",
	}))

	assert.Equal(t, []stageCall{{"seed_building", false, 45 * time.Second}}, spy.calls)
}

func TestHandleSeedBuildResult_FailedPayloadCarriesCandidateSchema(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-fail-schema"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "csv parse",
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)

	// Use map[string]any so the uniform payload (which includes array fields
	// like per_node and failing_nodes) unmarshals without error.
	var payload map[string]any
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	assert.Equal(t, "_candidate_rel_seed_fail_schema", payload["candidate_schema"],
		"release.rejected:v1 must carry candidate_schema so execution-controller can tear down the schema")
}

// topoTwoSeeds returns a topology with two dbt-seeds so we can test the
// per_node seed-build failure path with multiple entries.
func topoTwoSeeds() release.Topology {
	return release.Topology{
		{UniqueID: "analytics.seed_fx_rates_eur", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "seed_fx_rates_eur"},
		{UniqueID: "analytics.seed_equities", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "seed_equities"},
	}
}

// TestHandleSeedBuildResult_Failed_EmitsUniformRejected verifies that a
// seed-build failure emits a release.rejected:v1 outbox payload with the
// canonical uniform shape: stage="seed_build", reason="seed_build_failed",
// repo, commit_sha, code_bundle_uri, failing_nodes, per_node with dbt_log_uri
// per entry, and candidate_schema. It also verifies that the release
// aggregate records a seed_build-stage PerNodeResult with Stage=="seed_build".
func TestHandleSeedBuildResult_Failed_EmitsUniformRejected(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-uniform"
	putSeedBuildingRelease(t, store, deps, releaseID, topoTwoSeeds())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "failed", DBTLogURI: "s3://logs/seed_eur.log"},
			{NodeID: "analytics.seed_equities", Status: "ok", DBTLogURI: "s3://logs/seed_eq.log"},
		},
		ErrorDetail: "csv parse failure",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "seed_build_failed", r.FailReason())

	// The aggregate must record per-node seed-build stage results.
	require.NotEmpty(t, r.PerNodeResults())
	assert.Equal(t, "seed_build", r.PerNodeResults()[0].Stage)

	// The outbox payload must match the canonical uniform rejected shape.
	e := findEntry(t, store, streams.ReleaseRejectedV1)

	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(e.Payload, &topLevel))

	var stage string
	require.NoError(t, json.Unmarshal(topLevel["stage"], &stage))
	assert.Equal(t, "seed_build", stage)

	var reason string
	require.NoError(t, json.Unmarshal(topLevel["reason"], &reason))
	assert.Equal(t, "seed_build_failed", reason)

	var repo string
	require.NoError(t, json.Unmarshal(topLevel["repo"], &repo))
	assert.Equal(t, "acme/demo", repo)

	var commitSHA string
	require.NoError(t, json.Unmarshal(topLevel["commit_sha"], &commitSHA))
	assert.Equal(t, "cafebabe", commitSHA)

	var codeBundleURI string
	require.NoError(t, json.Unmarshal(topLevel["code_bundle_uri"], &codeBundleURI))
	assert.Equal(t, "s3://continuo/code-bundles/rel-seed-uniform/bundle.json", codeBundleURI,
		"code_bundle_uri must come from the release aggregate, set at parse time")

	var failingNodes []string
	require.NoError(t, json.Unmarshal(topLevel["failing_nodes"], &failingNodes))
	assert.Equal(t, []string{"analytics.seed_fx_rates_eur"}, failingNodes)

	var perNode []struct {
		NodeID    string `json:"node_id"`
		Status    string `json:"status"`
		DBTLogURI string `json:"dbt_log_uri"`
	}
	require.NoError(t, json.Unmarshal(topLevel["per_node"], &perNode))
	require.Len(t, perNode, 2)
	// Collect statuses from all per_node entries to verify both are present.
	statuses := make([]string, 0, len(perNode))
	for _, n := range perNode {
		statuses = append(statuses, n.Status)
		assert.NotEmpty(t, n.DBTLogURI, "each per_node entry must carry its dbt_log_uri")
	}
	assert.Contains(t, statuses, "failed")
	assert.Contains(t, statuses, "ok")

	// candidate_schema must be preserved alongside the new uniform fields.
	var candidateSchema string
	require.NoError(t, json.Unmarshal(topLevel["candidate_schema"], &candidateSchema))
	assert.Equal(t, "_candidate_rel_seed_uniform", candidateSchema)

	// A candidate's terminal decision also emits release_check.finished:v1.
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// TestHandleSeedBuildResult_OKThenValidationCompletePromotes proves the
// seed-build leg leaves the persisted validation set equal to what execution-controller
// actually emits per-node events for (the non-seed models). After the seed
// builds ok, only the downstream model is checked, so only that node's per-node
// result lands. The validation terminal (kind=complete) must then PROMOTE, not stall
// by rejecting over the seed, which is not part of the release's validation set.
func TestHandleSeedBuildResult_OKThenValidationCompletePromotes(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-then-validate"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	// The persisted validation set keeps the built seed, whose check is a
	// node of the validation leg like the model, so the barrier's expected
	// set matches execution-controller's per-node emissions.
	r := mustGetRelease(t, store, releaseID)
	require.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"model.fin.report", "seed.core.fx"}, r.ValidationNodeIDs())

	seedValidationNodes(t, deps, releaseID, []handlers.NodeResult{
		{NodeID: "seed.core.fx", Status: "ok"},
		{NodeID: "model.fin.report", Status: "ok"},
	})

	require.NoError(t, handlers.HandleValidationResult(ctx(t), deps, handlers.HandleValidationResultInput{
		ReleaseID:       releaseID,
		AggregateStatus: "ok",
	}))

	r = mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusPromoted, r.Status(),
		"seed-build then per-node validation-ok must promote, not hang on the barrier")
	assert.NotNil(t, findEntry(t, store, streams.ReleasePromotedV1))
}

func TestHandleSeedBuildResult_UnknownReleaseDropped(t *testing.T) {
	deps, store := newTestDeps(t)
	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "nope", Status: "ok",
	}))
	// no panic, no outbox
	assert.Equal(t, 0, outboxCount(t, store))
}

// A release whose only change is a seed checks that seed: its validation leg
// is the seed's check alone, and nothing promotes before it passes.
func TestHandleSeedBuildResult_ASeedOnlyReleaseChecksItsSeed(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-only"
	putSeedBuildingRelease(t, store, deps, releaseID, compiledHere(topoSeedOnly(), releaseID))

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	entry := lastOutbox(t, store)
	require.Equal(t, streams.ValidationRequestedV1, entry.StreamName)
	nodes := decodeValidationNodes(t, entry)
	assert.Equal(t, []string{"seed.core.fx"}, nodeUniqueIDs(nodes))
	assert.Equal(t, "check_seed", nodes[0]["validation_op"])
	for _, e := range store.OutboxEntries() {
		assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName)
	}
}

// topoSeedsWithFilePath returns a topology with two dbt-seeds that each carry
// an OriginalFilePath and ProjectName, so the rejection payload can include
// the source location for the remediation agent.
func topoSeedsWithFilePath() release.Topology {
	return release.Topology{
		{UniqueID: "analytics.seed_fx_rates_eur", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "seed_fx_rates_eur",
			OriginalFilePath: "seeds/seed_fx_rates_eur.csv"},
		{UniqueID: "analytics.seed_equities", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "seed_equities",
			OriginalFilePath: "seeds/seed_equities.csv"},
	}
}

// TestHandleSeedBuildResult_Failed_PerNodeCarriesFilePathAndProject verifies
// that when the candidate topology carries OriginalFilePath and ProjectName for
// a seed node, the release.rejected:v1 per_node entry includes those values so
// the remediation agent can locate the source file without querying
// GetNodeLocation (which only has promoted topology and cannot find
// newly-added seeds).
func TestHandleSeedBuildResult_Failed_PerNodeCarriesFilePathAndProject(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-fp"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "failed", DBTLogURI: "s3://logs/seed_eur.log"},
		},
		ErrorDetail: "csv parse failure",
	}))

	entry := findEntry(t, store, streams.ReleaseRejectedV1)

	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(entry.Payload, &topLevel))

	var perNode []struct {
		NodeID   string `json:"node_id"`
		FilePath string `json:"file_path"`
		Project  string `json:"project"`
	}
	require.NoError(t, json.Unmarshal(topLevel["per_node"], &perNode))
	require.Len(t, perNode, 1)
	assert.Equal(t, "seeds/seed_fx_rates_eur.csv", perNode[0].FilePath,
		"file_path must be taken from the candidate topology's OriginalFilePath")
	assert.Equal(t, "svc-fin", perNode[0].Project,
		"project must be taken from the candidate topology's ProjectName")
}

// putSeedBuildingFix mirrors putSeedBuildingRelease but seeds a
// fix's release check (via seedToParsingFix's Received → AdvanceQueue →
// HandleCompileResult(ok) sequence) instead of a candidate.
func putSeedBuildingFix(t *testing.T, releaseID string, project string, topo release.Topology) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := seedToParsingFix(t, releaseID, map[string]string{project: "img-" + project})

	require.NoError(t, parseHoldingEveryTable(ctx(t), deps, handlers.HandleParsedManifestInput{
		ReleaseID: releaseID, Status: "ok", TopologyRef: putTopology(t, deps, releaseID, topo),
	}))

	r := mustGetRelease(t, store, releaseID)
	require.Equal(t, releasecheck.StatusSeedBuilding, r.Status(),
		"putSeedBuildingFix: the fix's release check must be in seed_building after HandleParsedManifest")
	return deps, store
}

// TestHandleSeedBuildResult_Fix_Failed_NoReleaseRejected_FinishedEmitted
// verifies a fix's seed-build failure ends the check at Failed,
// emits no release.rejected:v1 at all (a fix's release check failure is never a
// release rejection — Global Constraint), and emits release_check.finished:v1
// with outcome "failed" and the check's candidate_schema.
func TestHandleSeedBuildResult_Fix_Failed_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	releaseID := "rel-verify-seed-fail"
	deps, store := putSeedBuildingFix(t, releaseID, "svc-fin", topoSeedPlusModel())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "csv parse",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Equal(t, "seed_build_failed", r.FailReason())
	assert.Nil(t, r.RejectionPayload(), "a fix's release check stores no rejection payload")

	for _, e := range store.OutboxEntries() {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
			"a fix's seed-build failure must not be reported as a release rejection")
	}
	finished := findEntry(t, store, streams.ReleaseCheckFinishedV1)
	assert.Equal(t, "failed", outcomeOf(t, finished))
	var payload map[string]any
	require.NoError(t, json.Unmarshal(finished.Payload, &payload))
	assert.Equal(t, "_candidate_rel_verify_seed_fail", payload["candidate_schema"])
}

// TestHandleSeedBuildResult_Fix_SeedOnlyOK_PassesNoReleaseEvents_FinishedEmitted
// verifies a fix's release check whose only change is a seed (nothing left to
// validate after the built seed is excluded) ends at Passed rather than
// Promoted, touches neither the live release nor a production pointer, emits neither
// release.promoted:v1 nor release.rejected:v1, and emits
// release_check.finished:v1 with outcome "passed".
func TestHandleSeedBuildResult_Fix_SeedOnlyOK_PassesNoReleaseEvents_FinishedEmitted(t *testing.T) {
	releaseID := "rel-verify-seed-only"
	deps, store := putSeedBuildingFix(t, releaseID, "svc-fin", topoSeedOnly())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))
	require.Equal(t, releasecheck.StatusValidating, mustGetRelease(t, store, releaseID).Status(),
		"a fix's release check checks its built seed")
	seedValidationNodes(t, deps, releaseID, []handlers.NodeResult{{NodeID: "seed.core.fx", Status: "ok"}})
	require.NoError(t, handlers.HandleValidationResult(ctx(t), deps, handlers.HandleValidationResultInput{
		ReleaseID: releaseID, AggregateStatus: "ok",
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, releasecheck.StatusPassed, r.Status(),
		"a fix's release check whose seed check passes passes rather than promotes")
	assert.Equal(t, 0, store.LiveReleaseUpsertCalls(), "a fix's release check never writes the live release")
	assert.Nil(t, store.GetProductionPointer("svc-fin"), "a fix's release check never writes a production pointer")

	for _, e := range store.OutboxEntries() {
		assert.NotEqual(t, streams.ReleasePromotedV1, e.StreamName)
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName)
	}
	assert.Equal(t, "passed", outcomeOf(t, findEntry(t, store, streams.ReleaseCheckFinishedV1)))
}

// The validation request a seed build's success sends names the releasing
// project and whether the check is a fix's, as the parse leg's does, and
// marks each node the fix changed, whose Job runs the fix's code with the
// verify login; a candidate release's marks none.
func TestHandleSeedBuildResult_OKValidationRequestNamesTheProjectAndMarksTheNodesTheFixChanged(t *testing.T) {
	for _, fix := range []bool{true, false} {
		t.Run(fmt.Sprintf("fix=%t", fix), func(t *testing.T) {
			releaseID := fmt.Sprintf("rel-seed-mark-%t", fix)
			var deps *handlers.Deps
			var store *fakeStore
			if fix {
				deps, store = putSeedBuildingFix(t, releaseID, "svc-fin", topoSeedPlusModel())
			} else {
				deps, store = newTestDeps(t)
				putSeedBuildingRelease(t, store, deps, releaseID, topoSeedPlusModel())
			}

			require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
				ReleaseID: releaseID, Status: "ok",
			}))

			entry := findEntry(t, store, streams.ValidationRequestedV1)
			var payload map[string]any
			require.NoError(t, json.Unmarshal(entry.Payload, &payload))
			assert.Equal(t, "svc-fin", payload["project"], releaseID)
			assert.Equal(t, fix, payload["fix"], releaseID)
			nodes := decodeValidationNodes(t, entry)
			require.Len(t, nodes, 2, releaseID)
			assert.Equal(t, fix, nodeByID(t, nodes, "model.fin.report")["changed_by_fix"] == true, releaseID)
			assert.Equal(t, fix, nodeByID(t, nodes, "seed.core.fx")["changed_by_fix"] == true, releaseID)
		})
	}
}

// seedBuildingFxRelease leaves a release in SeedBuilding with the design's
// seed reload notice stored: the candidate changes the columns of
// analytics.seed_fx_rates_eur, which two views and a table read.
func seedBuildingFxRelease(t *testing.T, releaseID string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := seedToParsing(t, releaseID, map[string]string{"finance": "sha-f"})
	candidate, prod := fxReleaseTopologies()
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	require.NoError(t, parseHoldingEveryTable(ctx(t), deps, handlers.HandleParsedManifestInput{
		ReleaseID: releaseID, Status: "ok", TopologyRef: putTopology(t, deps, releaseID, candidate),
	}))
	r := mustGetRelease(t, store, releaseID)
	require.Equal(t, releasecheck.StatusSeedBuilding, r.Status())
	require.Len(t, r.Notices(), 1)
	require.Equal(t, "reloads", r.Notices()[0].Prediction)
	return deps, store
}

// fxFindings lists the two views the promote-seed run rebuilds and one view in schema bi
// that continuo does not own.
func fxFindings() *seedreload.Findings {
	return &seedreload.Findings{DropSemantics: "drop_fails", Completeness: "exact", Checked: true, Dependents: []seedreload.Dependent{
		{Schema: "analytics", Name: "fx_rates_current", Kind: "view", Owner: "dbt", Depth: 1, Allowed: true},
		{Schema: "analytics", Name: "fx_rates_latest_eur", Kind: "view", Owner: "dbt", Depth: 2, Allowed: true},
		{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1},
	}}
}

func assertFxNoticeStops(t *testing.T, r *releasecheck.Check) {
	t.Helper()
	require.Len(t, r.Notices(), 1)
	n := r.Notices()[0]
	assert.Equal(t, "stops", n.Prediction)
	assert.Equal(t, "unowned_dependents", n.StopReason)
	assert.Equal(t, []release.OutsideObject{{Object: "bi.fx_rates_report", Kind: "view", Owner: "bi"}}, n.Warehouse.OutsideContinuo)
}

func TestHandleSeedBuildResult_AddsTheWarehouseFindingsToTheNotice(t *testing.T) {
	deps, store := seedBuildingFxRelease(t, "rel-findings-ok")

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rel-findings-ok", Status: "ok",
		PerNode: []handlers.NodeResult{{NodeID: "analytics.seed_fx_rates_eur", Status: "ok", DependentsCheck: fxFindings()}},
	}))

	r := mustGetRelease(t, store, "rel-findings-ok")
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assertFxNoticeStops(t, r)
}

func TestHandleSeedBuildResult_AddsTheWarehouseFindingsToTheNoticeOnAFailedLeg(t *testing.T) {
	deps, store := seedBuildingFxRelease(t, "rel-findings-failed")

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rel-findings-failed", Status: "failed", ErrorDetail: "load failed",
		PerNode: []handlers.NodeResult{{NodeID: "analytics.seed_fx_rates_eur", Status: "failed", DependentsCheck: fxFindings()}},
	}))

	r := mustGetRelease(t, store, "rel-findings-failed")
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assertFxNoticeStops(t, r)
}

func TestHandleSeedBuildResult_AnEntryWithoutFindingsLeavesTheNoticeAlone(t *testing.T) {
	deps, store := seedBuildingFxRelease(t, "rel-findings-none")

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rel-findings-none", Status: "ok",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "ok"},
			{NodeID: "analytics.not_a_noticed_seed", Status: "ok", DependentsCheck: fxFindings()},
		},
	}))

	r := mustGetRelease(t, store, "rel-findings-none")
	require.Len(t, r.Notices(), 1)
	assert.Equal(t, "reloads", r.Notices()[0].Prediction)
	assert.Empty(t, r.Notices()[0].Warehouse.OutsideContinuo)
}

// TestHandleSeedBuildResult_ANodeBuiltFromItsProductionShapeWaitsForNothing
// proves the seed-build leg's validation.requested:v1 plans the check as the
// parse leg does: model.core.up, which the rebuilt report reads, is built from
// its production shape with no upstream_node_ids and no candidate_tables, and
// model.core.top above it is not built.
func TestHandleSeedBuildResult_ANodeBuiltFromItsProductionShapeWaitsForNothing(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-shape"
	prod := release.Topology{
		{UniqueID: "model.core.top", ProjectName: "svc-core", NodeType: "dbt-model", SchemaName: "schema_core", TableName: "top",
			ResolvedRelationID: "schema_core.top", ContentHash: "h-top"},
		{UniqueID: "model.core.up", ProjectName: "svc-core", NodeType: "dbt-model", SchemaName: "schema_core", TableName: "up",
			ResolvedRelationID: "schema_core.up", ContentHash: "h-up", UpstreamUniqueIDs: []string{"model.core.top"}},
	}
	store.SeedProductionPointer(release.NewProductionPointer("svc-core", "prev", "s3://continuo/tenants/default/projects/svc-core/prev/manifest.json", release.Image{Tag: "sha-core"}, release.ManifestKindDbt, time.Unix(0, 0)))
	seedProd(t, deps, store, "prev", prod, time.Unix(50, 0).UTC())
	topo := append(release.Topology{}, prod...)
	topo = append(topo,
		release.Node{UniqueID: "seed.core.fx", ProjectName: "svc-fin", NodeType: "dbt-seed",
			SchemaName: "schema_fin", TableName: "fx", ImageTag: "sha-fin", ResolvedRelationID: "schema_fin.fx"},
		release.Node{UniqueID: "model.fin.report", ProjectName: "svc-fin", NodeType: "dbt-model",
			SchemaName: "schema_fin", TableName: "report", ImageTag: "sha-fin", ResolvedRelationID: "schema_fin.report",
			UpstreamUniqueIDs: []string{"seed.core.fx", "model.core.up"}},
	)
	putSeedBuildingRelease(t, store, deps, releaseID, topo)

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	entry := lastOutbox(t, store)
	require.Equal(t, streams.ValidationRequestedV1, entry.StreamName)
	var payload struct {
		Nodes []struct {
			UniqueID        string      `json:"unique_id"`
			ValidationOp    string      `json:"validation_op"`
			UpstreamNodeIDs []string    `json:"upstream_node_ids"`
			CandidateTables [][2]string `json:"candidate_tables"`
		} `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(entry.Payload, &payload))
	type planned struct {
		op        string
		upstreams []string
		tables    [][2]string
	}
	got := map[string]planned{}
	for _, n := range payload.Nodes {
		got[n.UniqueID] = planned{n.ValidationOp, n.UpstreamNodeIDs, n.CandidateTables}
	}
	assert.Equal(t, map[string]planned{
		"model.core.up":    {"build_from_prod", nil, [][2]string{}},
		"seed.core.fx":     {"check_seed", nil, [][2]string{}},
		"model.fin.report": {"build_from_sql", []string{"model.core.up", "seed.core.fx"}, [][2]string{{"schema_core", "up"}, {"schema_fin", "fx"}}},
	}, got, "the built seed is checked in the leg; model.core.top is not built")
	assert.Equal(t, []string{"model.core.up", "model.fin.report", "seed.core.fx"}, mustGetRelease(t, store, releaseID).ValidationNodeIDs())
}
