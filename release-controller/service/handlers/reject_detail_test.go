package handlers_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The stages below reject a release without any error text from
// execution-controller. These tests pin what release-controller records as the
// operator-facing detail instead: the nodes that did not pass and where they
// live, built from the topology, never from a log.

// --- validation ---

func TestHandleValidationResult_Rejected_DetailNamesTheFailingNodes(t *testing.T) {
	deps, store := seedToValidating(t, "rDetail")
	seedValidationNodes(t, deps, "rDetail", []handlers.NodeResult{
		{NodeID: "a", Status: "failed", DBTLogURI: "s3://l"},
		{NodeID: "b", Status: "ok"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rDetail", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rDetail")
	require.NoError(t, err)
	assert.Equal(t,
		fmt.Sprintf("1 of %d nodes failed validation: a (svc-a)", len(r.ValidationNodeIDs())),
		r.FailDetail())
}

func TestHandleValidationResult_Rejected_DetailCountsSkippedNodesApartFromFailedOnes(t *testing.T) {
	deps, store := seedToValidating(t, "rDetailAll")
	seedValidationNodes(t, deps, "rDetailAll", []handlers.NodeResult{
		{NodeID: "a", Status: "failed"},
		{NodeID: "b", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rDetailAll", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rDetailAll")
	require.NoError(t, err)
	assert.Equal(t,
		fmt.Sprintf("1 of %d nodes failed validation: a (svc-a); 1 was skipped because an upstream failed", len(r.ValidationNodeIDs())),
		r.FailDetail(),
		"a node skipped because its upstream failed is a consequence: counted, not listed as a failure")
}

func TestHandleValidationResult_Rejected_DetailNamesTheFailuresNotTheSkippedNodesAheadOfThem(t *testing.T) {
	// The nodes are stored in id order, so the skipped ones sort first. x and u
	// are changed and pass; f fails (upstream x); s is skipped because f failed
	// (upstream f and u). Only x changed upstream of a node that actually failed:
	// u sits upstream of the skipped node alone.
	deps, store := seedToValidatingWithURIs(t, "rDetailSkip")
	r, err := store.GetRelease("rDetailSkip")
	require.NoError(t, err)
	topo := release.Topology{
		{UniqueID: "a-skipped", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"b-failed", "u-unrelated"}, ContentHash: "h-s"},
		{UniqueID: "b-failed", ProjectName: "svc-a", UpstreamUniqueIDs: []string{"x-changed"}, ContentHash: "h-f"},
		{UniqueID: "u-unrelated", ProjectName: "svc-u", UpstreamUniqueIDs: []string{}, ContentHash: "new-u"},
		{UniqueID: "x-changed", ProjectName: "svc-x", UpstreamUniqueIDs: []string{}, ContentHash: "new-x"},
	}
	rewireValidating(t, store, r, topo, []string{"a-skipped", "b-failed", "u-unrelated", "x-changed"})
	seedProd(t, deps, store, "prev", release.Topology{
		{UniqueID: "a-skipped", ContentHash: "h-s"},
		{UniqueID: "b-failed", ContentHash: "h-f"},
		{UniqueID: "u-unrelated", ContentHash: "old-u"},
		{UniqueID: "x-changed", ContentHash: "old-x"},
	}, deps.Clock.Now())
	seedValidationNodes(t, deps, "rDetailSkip", []handlers.NodeResult{
		{NodeID: "a-skipped", Status: "skipped"},
		{NodeID: "b-failed", Status: "failed"},
		{NodeID: "u-unrelated", Status: "ok"},
		{NodeID: "x-changed", Status: "ok"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rDetailSkip", AggregateStatus: "failed",
	}))

	got, err := store.GetRelease("rDetailSkip")
	require.NoError(t, err)
	assert.Equal(t,
		"1 of 4 nodes failed validation: b-failed (svc-a); 1 was skipped because an upstream failed; changed upstream of the failing nodes: x-changed (svc-x)",
		got.FailDetail())
}

func TestHandleValidationResult_Rejected_DetailSaysSoWhenOnlyTheAggregateFailed(t *testing.T) {
	deps, store := seedToValidating(t, "rDetailAgg")
	seedValidationNodes(t, deps, "rDetailAgg", []handlers.NodeResult{{NodeID: "a", Status: "ok"}})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rDetailAgg", AggregateStatus: "failed",
	}))

	r, err := store.GetRelease("rDetailAgg")
	require.NoError(t, err)
	assert.Equal(t, "validation failed, but no per-node failure was recorded", r.FailDetail())
}

func TestHandleValidationResult_FixFails_DetailNamesTheFailingNodes(t *testing.T) {
	now := time.Unix(1_700_000_000, 0).UTC()
	deps, store := newDeps(now)
	r := releasecheck.NewFix("verify-rel-1-core-r1-t1", "core", release.Image{Tag: "img"}, "rel-1", 1, 1, "", release.ManifestKindDbt, now)
	require.NoError(t, r.TransitionToParsing(now))
	require.NoError(t, r.TransitionToValidating(store.storeTopology(r.ID(), release.Topology{{UniqueID: "model.core.orders", ProjectName: "core"}}), []string{"model.core.orders"}, now))
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "model.core.orders", Status: "failed"})
	store.SeedRelease(r)

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: r.ID(), AggregateStatus: "failed",
	}))

	got, err := store.GetRelease(r.ID())
	require.NoError(t, err)
	assert.Equal(t, "1 of 1 nodes failed validation: model.core.orders (core)", got.FailDetail(),
		"a failed fix's release check explains itself on the release check page the same way")
}

// --- seed build ---

func TestHandleSeedBuildResult_Failed_DetailNamesTheSeedsThatDidNotBuild(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-detail"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "failed", DBTLogURI: "s3://logs/eur.log"},
			{NodeID: "analytics.seed_equities", Status: "ok"},
		},
	}))

	r := mustGetRelease(t, store, releaseID)
	const want = "1 seed did not build: analytics.seed_fx_rates_eur (svc-fin)"
	assert.Equal(t, want, r.FailDetail())
	payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, want, payload["error_detail"], "the event carries the same explanation the release records")
}

func TestHandleSeedBuildResult_Failed_KeepsTheDetailTheProducerSends(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-keeps"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID:   releaseID,
		Status:      "failed",
		PerNode:     []handlers.NodeResult{{NodeID: "analytics.seed_fx_rates_eur", Status: "failed"}},
		ErrorDetail: "csv parse failure",
	}))

	assert.Equal(t, "csv parse failure", mustGetRelease(t, store, releaseID).FailDetail(),
		"text from the producer is the better explanation and is never replaced")
}

func TestHandleSeedBuildResult_Failed_DetailSaysSoWhenNoNodeIsNamed(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-bare"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed",
	}))

	assert.Equal(t, "seed build failed, but no per-node failure was recorded",
		mustGetRelease(t, store, releaseID).FailDetail())
}

// --- compile ---

func TestHandleCompileResult_PlainCompileFailure_DetailNamesWhatFailedToCompile(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-compile-detail"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode:   []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: "compile", DBTLogURI: "s3://c.log"}},
	}))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, "compile_failed", r.FailReason())
	const want = "dbt compile failed for: core"
	assert.Equal(t, want, r.FailDetail())
	payload := decodeJSON(t, findEntry(t, fakes, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, want, payload["error_detail"])
}

func TestHandleCompileResult_PlainCompileFailure_KeepsTheDetailTheProducerSends(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-compile-keeps"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID:   releaseID,
		Status:      "failed",
		PerNode:     []handlers.NodeResult{{NodeID: "core", Status: "failed"}},
		ErrorDetail: "Compilation Error in model daily_transactions",
	}))

	assert.Equal(t, "Compilation Error in model daily_transactions", mustGetRelease(t, fakes, releaseID).FailDetail())
}

func TestHandleCompileResult_UploadFailure_KeepsItsFixedExplanation(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-compile-upload"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode:   []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: "stage-out"}},
	}))

	assert.Equal(t, "continuo could not move the compile Job's files (the worker's stage-in or stage-out step, the copy of continuo-dbt into the pod, or the upload container); no change to the dbt project will fix this",
		mustGetRelease(t, fakes, releaseID).FailDetail(),
		"a failure attributed to a pod container already has a precise explanation")
}

// --- candidate schema not created ---

// A seed-build leg whose candidate schema could not be created built no
// seed: the release is rejected candidate_schema_not_created, which no change
// to the release's code fixes, with the schema Job's message as its detail.
func TestHandleSeedBuildResult_ACandidateSchemaNotCreatedRejectsWithTheJobsMessage(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-no-schema"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "skipped"},
			{NodeID: "analytics.seed_equities", Status: "skipped"},
		},
		ErrorDetail:               "permission denied for database warehouse",
		CandidateSchemaNotCreated: true,
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, string(pkg_model.RejectReasonCandidateSchemaNotCreated), r.FailReason())
	assert.Equal(t, "permission denied for database warehouse", r.FailDetail())
	assert.False(t, pkg_model.RejectReasonCandidateSchemaNotCreated.Healable(), "remediation drops it: no model call")
	payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, "candidate_schema_not_created", payload["reason"])
	assert.Equal(t, "permission denied for database warehouse", payload["error_detail"])
}

// A validation leg whose candidate schema could not be created ran no node:
// the release is rejected candidate_schema_not_created with the schema
// Job's message, not validation_failed.
func TestHandleValidationResult_ACandidateSchemaNotCreatedRejectsWithTheJobsMessage(t *testing.T) {
	deps, store := seedToValidating(t, "rNoSchema")
	seedValidationNodes(t, deps, "rNoSchema", []handlers.NodeResult{
		{NodeID: "a", Status: "skipped"},
		{NodeID: "b", Status: "skipped"},
	})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rNoSchema", AggregateStatus: "failed",
		ErrorDetail: "permission denied for database warehouse", CandidateSchemaNotCreated: true,
	}))

	r, err := store.GetRelease("rNoSchema")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonCandidateSchemaNotCreated), r.FailReason())
	assert.Equal(t, "permission denied for database warehouse", r.FailDetail())
	payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, "candidate_schema_not_created", payload["reason"])
}

// --- a recipe the worker refused ---

// refusalSentence is the worker's sentence for a recipe whose role the
// project does not map, as a leg result carries it in error_detail.
const refusalSentence = "refused (unknown_secret_role): container compile names the role warehouse_verify, which the worker's " +
	"settings (WORKER_SECRET_ROLES) map to no Secret for the project core"

// A compile the worker refused before its Job ran (a role the project does
// not map) is rejected recipe_refused with the worker's sentence: no change
// to the release's code fixes a setting, so remediation makes no model call.
func TestHandleCompileResult_ARefusedRecipeRejectsRecipeRefusedWithTheWorkersSentence(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-compile-refused"
	putCompilingRelease(t, store, deps, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), deps, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "failed", PerNode: []handlers.NodeResult{{NodeID: "core", Status: "failed"}},
		ErrorDetail: refusalSentence, RecipeRefused: true,
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.Equal(t, refusalSentence, r.FailDetail())
	assert.False(t, pkg_model.RejectReasonRecipeRefused.Healable(), "remediation drops it: no model call")
	payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, "recipe_refused", payload["reason"])
	assert.Equal(t, "compile", payload["stage"])
	assert.Equal(t, refusalSentence, payload["error_detail"])
}

// A seed build one of whose seeds the worker refused is rejected
// recipe_refused with the worker's sentence, not seed_build_failed.
func TestHandleSeedBuildResult_ARefusedRecipeRejectsRecipeRefusedWithTheWorkersSentence(t *testing.T) {
	deps, store := newTestDeps(t)
	releaseID := "rel-seed-refused"
	putSeedBuildingRelease(t, store, deps, releaseID, topoSeedsWithFilePath())

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: releaseID, Status: "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "analytics.seed_fx_rates_eur", Status: "failed"},
			{NodeID: "analytics.seed_equities", Status: "skipped"},
		},
		ErrorDetail: refusalSentence, RecipeRefused: true,
	}))

	r := mustGetRelease(t, store, releaseID)
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.Equal(t, refusalSentence, r.FailDetail())
	payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
	assert.Equal(t, "recipe_refused", payload["reason"])
	assert.Equal(t, "seed_build", payload["stage"])
}

// A validation one of whose nodes the worker refused is rejected
// recipe_refused, its detail the summary of the failed nodes followed by the
// worker's sentence, not validation_failed.
func TestHandleValidationResult_ARefusedRecipeRejectsRecipeRefusedWithTheWorkersSentence(t *testing.T) {
	deps, store := seedToValidating(t, "rRefused")
	seedValidationNodes(t, deps, "rRefused", []handlers.NodeResult{{NodeID: "a", Status: "failed"}})

	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rRefused", AggregateStatus: "failed", ErrorDetail: refusalSentence, RecipeRefused: true,
	}))

	r, err := store.GetRelease("rRefused")
	require.NoError(t, err)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.True(t, strings.HasSuffix(r.FailDetail(), "; "+refusalSentence), "detail %q ends with the worker's sentence", r.FailDetail())
	assert.Equal(t, "recipe_refused", decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)["reason"])
}

// A leg whose candidate schema was not created because the worker refused
// the schema Job's recipe is rejected recipe_refused, with the worker's
// sentence alone as the detail: the cure is a setting, and the warehouse
// refused nothing.
func TestLegResults_ASchemaJobTheWorkerRefusedRejectsRecipeRefused(t *testing.T) {
	deps, store := newTestDeps(t)
	putSeedBuildingRelease(t, store, deps, "rel-seed-schema-refused", topoSeedsWithFilePath())
	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
		ReleaseID: "rel-seed-schema-refused", Status: "failed",
		PerNode:     []handlers.NodeResult{{NodeID: "analytics.seed_fx_rates_eur", Status: "skipped"}},
		ErrorDetail: refusalSentence, CandidateSchemaNotCreated: true, RecipeRefused: true,
	}))
	r := mustGetRelease(t, store, "rel-seed-schema-refused")
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.Equal(t, refusalSentence, r.FailDetail())

	vdeps, vstore := seedToValidating(t, "rValSchemaRefused")
	seedValidationNodes(t, vdeps, "rValSchemaRefused", []handlers.NodeResult{{NodeID: "a", Status: "skipped"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), vdeps, handlers.HandleValidationResultInput{
		ReleaseID: "rValSchemaRefused", AggregateStatus: "failed", ErrorDetail: refusalSentence,
		CandidateSchemaNotCreated: true, RecipeRefused: true,
	}))
	v, err := vstore.GetRelease("rValSchemaRefused")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), v.FailReason())
	assert.Equal(t, refusalSentence, v.FailDetail())
}

// A validation one of whose nodes the worker refused with no sentence of its
// own is still rejected recipe_refused, its detail the summary alone.
func TestHandleValidationResult_ARefusalWithNoSentenceLeavesTheSummaryAlone(t *testing.T) {
	deps, store := seedToValidating(t, "rRefusedNoText")
	seedValidationNodes(t, deps, "rRefusedNoText", []handlers.NodeResult{{NodeID: "a", Status: "failed"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rRefusedNoText", AggregateStatus: "failed", RecipeRefused: true,
	}))
	r, err := store.GetRelease("rRefusedNoText")
	require.NoError(t, err)
	assert.Equal(t, string(pkg_model.RejectReasonRecipeRefused), r.FailReason())
	assert.False(t, strings.HasSuffix(r.FailDetail(), "; "), "detail %q", r.FailDetail())
}
