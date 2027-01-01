package releasecheck_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewCandidate_IsReceived(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc1", release.Image{Tag: "sha-abc"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	assert.Equal(t, releasecheck.StatusReceived, r.Status())
}

func TestNewCandidate_InitialisesImageTags(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc1", release.Image{Tag: "sha-abc"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	assert.Equal(t, map[string]string{"svc1": "sha-abc"}, r.ImageTags())
	assert.Equal(t, "svc1", r.ChangedProject())
}

func TestCheck_TransitionReceivedToParsing(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	assert.Equal(t, releasecheck.StatusParsing, r.Status())
}

func TestCheck_TransitionParsingToValidating(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(2, 0)))
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"n"}, r.ValidationNodeIDs())
}

func TestCheck_TransitionValidatingToPromoted(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(2, 0)))
	require.NoError(t, r.Promote(time.Unix(3, 0)))
	assert.Equal(t, releasecheck.StatusPromoted, r.Status())
}

func TestCheck_TransitionValidatingToRejected(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(2, 0)))
	require.NoError(t, r.Fail("validation_failed", "", []string{"n"}, time.Unix(3, 0)))
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "validation_failed", r.FailReason())
}

func TestCheck_CannotSkipStates(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	assert.Error(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(1, 0)))
	assert.Error(t, r.Promote(time.Unix(1, 0)))
}

// A check that ended keeps the result it holds of a node, and still takes the result of a
// node it holds none of.
func TestUpsertStageResult_AnEndedCheckKeepsTheResultItHolds(t *testing.T) {
	r := releasecheck.NewCandidate("rel-1", "svc", release.Image{Tag: "t"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0).UTC())
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0).UTC()))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"a", "b"}, time.Unix(2, 0).UTC()))
	require.True(t, r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "a", Status: "ok"}))
	require.NoError(t, r.Promote(time.Unix(3, 0).UTC()))

	assert.False(t, r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "a", Status: "ok", DBTLogURI: "s3://late"}))
	assert.True(t, r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "b", Status: "ok"}))
	assert.Equal(t, []releasecheck.NodeValidationResult{
		{Stage: "validation", NodeID: "a", Status: "ok"}, {Stage: "validation", NodeID: "b", Status: "ok"},
	}, r.PerNodeResults())
}

func TestCheck_CannotDoublePromote(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(2, 0)))
	require.NoError(t, r.Promote(time.Unix(3, 0)))
	assert.Error(t, r.Promote(time.Unix(4, 0)))
}

func TestCheck_TransitionsAreRecorded(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(1, 0)))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"n"}, time.Unix(2, 0)))
	transitions := r.Transitions()
	require.Len(t, transitions, 3)
	assert.Equal(t, releasecheck.StatusReceived, transitions[0].To)
	assert.Equal(t, releasecheck.StatusParsing, transitions[1].To)
	assert.Equal(t, releasecheck.StatusValidating, transitions[2].To)
}

func TestCheck_SetAssembledImages(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc-a", release.Image{Tag: "tag-a"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	r.SetAssembledImages(map[string]release.Image{"svc-a": {Tag: "tag-a"}, "svc-b": {Tag: "tag-b"}})
	assert.Equal(t, map[string]string{"svc-a": "tag-a", "svc-b": "tag-b"}, r.ImageTags())
}

func TestRecordValidationResults_RetainedAcrossReject(t *testing.T) {
	r := releasecheck.NewCandidate("rX", "svc", release.Image{Tag: "t"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(1, 0).UTC())
	require.NoError(t, r.TransitionToParsing(time.Unix(2, 0).UTC()))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"a"}, time.Unix(3, 0).UTC()))

	r.RecordValidationResults([]releasecheck.NodeValidationResult{
		{NodeID: "a", Status: "failed", DBTLogURI: "k/a.log", DurationMS: 12},
	})
	require.NoError(t, r.Fail("validation_failed", "", []string{"a"}, time.Unix(4, 0).UTC()))

	assert.Equal(t, []releasecheck.NodeValidationResult{
		{Stage: "validation", NodeID: "a", Status: "failed", DBTLogURI: "k/a.log", DurationMS: 12},
	}, r.PerNodeResults())
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
}

func TestRecordValidationResults_RetainedAcrossPromote(t *testing.T) {
	r := releasecheck.NewCandidate("rY", "svc", release.Image{Tag: "t"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(1, 0).UTC())
	require.NoError(t, r.TransitionToParsing(time.Unix(2, 0).UTC()))
	require.NoError(t, r.TransitionToValidating(release.TopologyRef{}, []string{"a"}, time.Unix(3, 0).UTC()))
	r.RecordValidationResults([]releasecheck.NodeValidationResult{{NodeID: "a", Status: "ok"}})
	require.NoError(t, r.Promote(time.Unix(4, 0).UTC()))
	assert.Equal(t, []releasecheck.NodeValidationResult{{Stage: "validation", NodeID: "a", Status: "ok"}}, r.PerNodeResults())
}

func TestUpsertStageResult_AddsThenReplacesByStageAndNode(t *testing.T) {
	r := releasecheck.NewCandidate("rel-1", "svc", release.Image{Tag: "t"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0).UTC())
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "a", Status: "ok"})
	r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "b", Status: "failed"})
	// Replace a's outcome; b and stage untouched.
	assert.True(t, r.UpsertStageResult("validation", releasecheck.NodeValidationResult{NodeID: "a", Status: "failed", DBTLogURI: "s3://l"}))

	got := r.PerNodeResults()
	require.Len(t, got, 2)
	byNode := map[string]releasecheck.NodeValidationResult{}
	for _, n := range got {
		require.Equal(t, "validation", n.Stage)
		byNode[n.NodeID] = n
	}
	assert.Equal(t, "failed", byNode["a"].Status)
	assert.Equal(t, "s3://l", byNode["a"].DBTLogURI)
	assert.Equal(t, "failed", byNode["b"].Status)
}

func TestNewCandidate_CarriesProvenance(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc1", release.Image{Tag: "sha-abc"}, false, false, "acme/demo", "deadbeefcafe", release.ManifestKindDbt, time.Unix(0, 0))
	assert.Equal(t, "acme/demo", r.Repo())
	assert.Equal(t, "deadbeefcafe", r.CommitSHA())
}

func TestCheck_RehydrateRoundTripsProvenance(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:        "r1",
		Kind:      releasecheck.KindCandidate,
		Status:    releasecheck.StatusRejected,
		Repo:      "acme/demo",
		CommitSHA: "deadbeefcafe",
	})
	assert.Equal(t, "acme/demo", r.Repo())
	assert.Equal(t, "deadbeefcafe", r.CommitSHA())
}

func TestCheck_SetCodeBundleURIRoundTrips(t *testing.T) {
	r := releasecheck.NewCandidate("sha-abc", "svc1", release.Image{Tag: "sha-abc"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
	assert.Equal(t, "", r.CodeBundleURI(), "unset code_bundle_uri defaults to empty")
	r.SetCodeBundleURI("s3://b/code-bundles/r/bundle.json")
	assert.Equal(t, "s3://b/code-bundles/r/bundle.json", r.CodeBundleURI())
}

func TestCheck_RehydrateRoundTripsCodeBundleURI(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:            "r1",
		Kind:          releasecheck.KindCandidate,
		Status:        releasecheck.StatusValidating,
		CodeBundleURI: "s3://b/code-bundles/r/bundle.json",
	})
	assert.Equal(t, "s3://b/code-bundles/r/bundle.json", r.CodeBundleURI())
}

var (
	lifecycleT0 = time.Unix(1, 0)
	lifecycleT1 = time.Unix(2, 0)
)

func newReceivedCandidate(t *testing.T) *releasecheck.Check {
	t.Helper()
	return releasecheck.NewCandidate("sha-abc", "svc", release.Image{Tag: "tag"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, time.Unix(0, 0))
}

func newParsingCandidate(t *testing.T) *releasecheck.Check {
	t.Helper()
	r := newReceivedCandidate(t)
	require.NoError(t, r.TransitionToParsing(lifecycleT0))
	return r
}

func TestTransitionToSeedBuilding_FromParsing(t *testing.T) {
	r := newParsingCandidate(t)
	topo := release.TopologyRef{URI: "s3://continuo/tenants/default/topologies/rel-1/topology.json.gz", SHA256: "ab", NodeCount: 1}
	require.NoError(t, r.TransitionToSeedBuilding(topo, []string{"seed.core.fx"}, lifecycleT0))
	assert.Equal(t, releasecheck.StatusSeedBuilding, r.Status())
	assert.Equal(t, topo, r.CandidateTopologyRef())
	assert.Equal(t, []string{"seed.core.fx"}, r.ValidationNodeIDs())
}

func TestTransitionFromSeedBuilding_ToValidating(t *testing.T) {
	r := newParsingCandidate(t)
	require.NoError(t, r.TransitionToSeedBuilding(release.TopologyRef{}, []string{"seed.core.fx", "model.fin.report"}, lifecycleT0))
	require.NoError(t, r.TransitionFromSeedBuilding(lifecycleT1))
	assert.Equal(t, releasecheck.StatusValidating, r.Status())
	assert.Equal(t, []string{"seed.core.fx", "model.fin.report"}, r.ValidationNodeIDs(),
		"the validation leg checks the built seed too, so the set stays whole")
}

func TestTransitionToSeedBuilding_RejectsWrongSource(t *testing.T) {
	r := newReceivedCandidate(t) // status=received
	require.Error(t, r.TransitionToSeedBuilding(release.TopologyRef{}, nil, lifecycleT0))
}

func TestTransitionToRejected_FromSeedBuilding(t *testing.T) {
	r := newParsingCandidate(t)
	require.NoError(t, r.TransitionToSeedBuilding(release.TopologyRef{}, nil, lifecycleT0))
	require.NoError(t, r.Fail("seed_build_failed", "", nil, lifecycleT1))
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
}

func TestTransitionToCompiling_FromReceived(t *testing.T) {
	r := newReceivedCandidate(t)
	require.NoError(t, r.TransitionToCompiling(lifecycleT0))
	assert.Equal(t, releasecheck.StatusCompiling, r.Status())
}

func TestTransitionFromCompiling_ToParsing(t *testing.T) {
	r := newReceivedCandidate(t)
	require.NoError(t, r.TransitionToCompiling(lifecycleT0))
	require.NoError(t, r.TransitionFromCompiling(lifecycleT1))
	assert.Equal(t, releasecheck.StatusParsing, r.Status())
}

func TestTransitionToCompiling_RejectsWrongSource(t *testing.T) {
	r := newParsingCandidate(t) // already parsing
	require.Error(t, r.TransitionToCompiling(lifecycleT0))
}

func TestTransitionToRejected_FromCompiling(t *testing.T) {
	r := newReceivedCandidate(t)
	require.NoError(t, r.TransitionToCompiling(lifecycleT0))
	require.NoError(t, r.Fail("compile_failed", "", nil, lifecycleT1))
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
}

func TestTransitionToRejected_PersistsDetail(t *testing.T) {
	r := releasecheck.NewCandidate("rel-1", "finance", release.Image{Tag: "tag"}, false, false, "owner/repo", "abc123", release.ManifestKindDbt, time.Unix(1, 0))
	require.NoError(t, r.TransitionToParsing(time.Unix(2, 0)))

	require.NoError(t, r.Fail(
		"duplicate_table",
		"analytics.orders is produced by finance (models/orders.sql) and marketing (models/orders.sql)",
		[]string{"analytics.orders"},
		time.Unix(3, 0),
	))

	assert.Equal(t, "duplicate_table", r.FailReason())
	assert.Equal(t,
		"analytics.orders is produced by finance (models/orders.sql) and marketing (models/orders.sql)",
		r.FailDetail())
	assert.Equal(t, []string{"analytics.orders"}, r.FailingNodes())
}

func TestRecordStageResults_ReplacesPerStage(t *testing.T) {
	r := releasecheck.NewCandidate("rel-1", "core", release.Image{Tag: "tag"}, false, false, "o/r", "sha", release.ManifestKindDbt, time.Now())
	r.RecordStageResults("compile", []releasecheck.NodeValidationResult{
		{Stage: "compile", NodeID: "core", Status: "failed", DBTLogURI: "s3://c.log"},
	})
	r.RecordStageResults("validation", []releasecheck.NodeValidationResult{
		{Stage: "validation", NodeID: "analytics.x", Status: "ok"},
	})
	// re-deliver compile: must replace, not duplicate
	r.RecordStageResults("compile", []releasecheck.NodeValidationResult{
		{Stage: "compile", NodeID: "core", Status: "failed", DBTLogURI: "s3://c2.log"},
	})
	got := r.PerNodeResults()
	if len(got) != 2 {
		t.Fatalf("want 2 results (1 compile + 1 validation), got %d", len(got))
	}
	var compile releasecheck.NodeValidationResult
	for _, n := range got {
		if n.Stage == "compile" {
			compile = n
		}
	}
	if compile.DBTLogURI != "s3://c2.log" {
		t.Fatalf("compile result not replaced: %q", compile.DBTLogURI)
	}
}

func TestStartRound_IncrementsUpToCap(t *testing.T) {
	now := time.Date(2026, 8, 27, 0, 0, 0, 0, time.UTC)
	r := releasecheck.NewCandidate("rel-1", "finance", release.Image{Tag: "abc"}, false, false, "o/r", "sha", release.ManifestKindDbt, now)
	require.NoError(t, r.TransitionToCompiling(now))
	require.NoError(t, r.Fail("compile_failed", "", []string{"finance"}, now))
	require.Equal(t, 1, r.Round())

	n, err := r.StartRound(now)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	n, err = r.StartRound(now)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	_, err = r.StartRound(now)
	require.ErrorIs(t, err, releasecheck.ErrRoundsExhausted)

	last := r.Transitions()[len(r.Transitions())-1]
	require.Equal(t, "round_started", string(last.To))
}

func TestStartRound_RequiresRejected(t *testing.T) {
	now := time.Date(2026, 8, 27, 0, 0, 0, 0, time.UTC)
	r := releasecheck.NewCandidate("rel-1", "finance", release.Image{Tag: "abc"}, false, false, "o/r", "sha", release.ManifestKindDbt, now)
	_, err := r.StartRound(now)
	require.ErrorIs(t, err, releasecheck.ErrNotRejected)
}

func TestRehydrate_CarriesRoundAndPayload(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{ID: "rel-1", Kind: releasecheck.KindCandidate, Status: releasecheck.StatusRejected, Round: 2, RejectionPayload: []byte(`{"a":1}`)})
	require.Equal(t, 2, r.Round())
	require.JSONEq(t, `{"a":1}`, string(r.RejectionPayload()))
	require.Equal(t, 1, releasecheck.Rehydrate(releasecheck.RehydrateInput{ID: "rel-2", Kind: releasecheck.KindCandidate, Status: releasecheck.StatusRejected}).Round(), "zero rehydrates as round 1")
}

func TestNewCandidate_BootstrapFlag(t *testing.T) {
	now := time.Unix(100, 0).UTC()

	plain := releasecheck.NewCandidate("r1", "svc-a", release.Image{Tag: "sha-a"}, false, false, "acme/demo", "deadbeef", release.ManifestKindDbt, now)
	assert.False(t, plain.IsBootstrap())

	boot := releasecheck.NewCandidate("r2", "svc-a", release.Image{Tag: "sha-a"}, true, false, "acme/demo", "deadbeef", release.ManifestKindDbt, now)
	assert.True(t, boot.IsBootstrap())
}

func TestRehydrate_PreservesBootstrap(t *testing.T) {
	r := releasecheck.Rehydrate(releasecheck.RehydrateInput{
		ID:        "r3",
		Kind:      releasecheck.KindCandidate,
		Status:    releasecheck.StatusReceived,
		Bootstrap: true,
	})
	assert.True(t, r.IsBootstrap())
}
