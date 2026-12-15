package handlers_test

import (
	"encoding/json"
	"testing"

	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const finDigest = "sha256:f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1f1"

// legRequest is the part of a seed.build.requested:v1 or validation.requested:v1
// payload that names images.
type legRequest struct {
	ImageTags    map[string]string `json:"image_tags"`
	ImageDigests map[string]string `json:"image_digests"`
	Seeds        []map[string]any  `json:"seeds"`
	Nodes        []map[string]any  `json:"nodes"`
}

func decodeLegRequest(t *testing.T, payload []byte) legRequest {
	t.Helper()
	var p legRequest
	require.NoError(t, json.Unmarshal(payload, &p))
	return p
}

// releaseThroughSeedBuild takes a stored release of svc-fin, with the image
// digest given (none when empty), from the queue to its seed-build leg on a
// topology whose nodes carry what topology-controller joins onto them.
func releaseThroughSeedBuild(t *testing.T, releaseID, digest string) (*handlers.Deps, *fakeStore) {
	t.Helper()
	deps, store := newTestDeps(t)
	store.SeedRelease(releasecheck.NewCandidate(releaseID, "svc-fin", release.Image{Tag: "sha-fin", Digest: digest},
		false, false, "acme/demo", "cafebabe", release.ManifestKindDbt, deps.Clock.Now()))
	require.NoError(t, handlers.AdvanceQueue(ctx(t), deps))
	require.NoError(t, handlers.HandleCompileResult(ctx(t), deps, handlers.HandleCompileResultInput{ReleaseID: releaseID, Status: "ok"}))
	topo := topoSeedPlusModel()
	for i := range topo {
		topo[i].ImageDigest = digest
	}
	require.NoError(t, parseHoldingEveryTable(ctx(t), deps, handlers.HandleParsedManifestInput{
		ReleaseID: releaseID, Status: "ok", TopologyRef: putTopology(t, deps, releaseID, topo),
	}))
	return deps, store
}

// A release whose project's image has a digest asks for every leg with it:
// the seed-build and validation requests name each project's digest beside
// its tag and each node's digest beside its tag, and promotion records the
// digest on the project's production pointer.
func TestARelease_WithAnImageDigest_NamesItInEveryLegAndOnItsProductionPointer(t *testing.T) {
	deps, store := releaseThroughSeedBuild(t, "rel-digest", finDigest)

	seedBuild := decodeLegRequest(t, findEntry(t, store, streams.SeedBuildRequestedV1).Payload)
	assert.Equal(t, map[string]string{"svc-fin": finDigest}, seedBuild.ImageDigests)
	require.Len(t, seedBuild.Seeds, 1)
	assert.Equal(t, "sha-fin", seedBuild.Seeds[0]["image_tag"])
	assert.Equal(t, finDigest, seedBuild.Seeds[0]["image_digest"])

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{ReleaseID: "rel-digest", Status: "ok"}))
	validation := decodeLegRequest(t, findEntry(t, store, streams.ValidationRequestedV1).Payload)
	assert.Equal(t, map[string]string{"svc-fin": finDigest}, validation.ImageDigests)
	require.Len(t, validation.Nodes, 2, "the model and the built seed's check")
	for _, n := range validation.Nodes {
		assert.Equal(t, finDigest, n["image_digest"], n["unique_id"])
	}

	seedValidationNodes(t, deps, "rel-digest", []handlers.NodeResult{
		{NodeID: "seed.core.fx", Status: "ok"}, {NodeID: "model.fin.report", Status: "ok"},
	})
	require.NoError(t, handlers.HandleValidationResult(ctx(t), deps, handlers.HandleValidationResultInput{ReleaseID: "rel-digest", AggregateStatus: "ok"}))
	pointer := store.GetProductionPointer("svc-fin")
	require.NotNil(t, pointer)
	assert.Equal(t, release.Image{Tag: "sha-fin", Digest: finDigest}, pointer.Image())
}

// A stored release that names no digest asks for
// its legs by tag alone: no node names a digest and the map of digests is
// empty.
func TestARelease_WithoutAnImageDigest_NamesNoneInItsLegs(t *testing.T) {
	deps, store := releaseThroughSeedBuild(t, "rel-tag", "")

	seedBuild := decodeLegRequest(t, findEntry(t, store, streams.SeedBuildRequestedV1).Payload)
	assert.Equal(t, map[string]string{}, seedBuild.ImageDigests)
	require.Len(t, seedBuild.Seeds, 1)
	assert.NotContains(t, seedBuild.Seeds[0], "image_digest")

	require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{ReleaseID: "rel-tag", Status: "ok"}))
	validation := decodeLegRequest(t, findEntry(t, store, streams.ValidationRequestedV1).Payload)
	assert.Equal(t, map[string]string{}, validation.ImageDigests)
	require.Len(t, validation.Nodes, 2, "the model and the built seed's check")
	for _, n := range validation.Nodes {
		assert.NotContains(t, n, "image_digest", n["unique_id"])
	}
}
