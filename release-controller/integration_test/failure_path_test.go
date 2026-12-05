//go:build integration

package integration_test

import (
	"context"
	"testing"

	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_FailedValidationKeepsLiveReleaseUnchanged(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()

	// Seed candidate through happy stages up to Validating
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, handlers.ReceiveCandidateInput{
		Project: "service-1", ReleaseID: "rFAIL", ImageTag: "sha-rFAIL", ImageDigest: testImageDigest,
		Repo: "acme/demo", CommitSHA: "deadbeefcafe1234",
	}))
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rFAIL",
		Status:    "ok",
	}))
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rFAIL", Status: "ok",
		TopologyRef: putTopology(t, deps, "rFAIL", release.Topology{
			{UniqueID: "a", ProjectName: "service-1"},
			{UniqueID: "b", ProjectName: "service-1", UpstreamUniqueIDs: []string{"a"}},
		}),
	}))

	// Project each node's result via the per-node stream, node b failing, then
	// deliver the slim terminal decision.
	for _, n := range []handlers.NodeValidationResultInput{
		{ReleaseID: "rFAIL", Stage: "validation", NodeID: "a", Status: "ok"},
		{ReleaseID: "rFAIL", Stage: "validation", NodeID: "b", Status: "failed", DBTLogURI: "s3://logs/b"},
	} {
		require.NoError(t, handlers.HandleNodeValidationResult(context.Background(), deps, n))
	}
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID:       "rFAIL",
		AggregateStatus: "partial_failed",
	}))

	r, _ := deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rFAIL")
	assert.Equal(t, releasecheck.StatusRejected, r.Status())

	require.Len(t, r.PerNodeResults(), 2)
	var bResult releasecheck.NodeValidationResult
	for _, n := range r.PerNodeResults() {
		if n.NodeID == "b" {
			bResult = n
		}
	}
	assert.Equal(t, "failed", bResult.Status)
	assert.Equal(t, "s3://logs/b", bResult.DBTLogURI)
	assert.Zero(t, bResult.DurationMS)

	live, _ := deps.NewUoW().LiveReleaseRepo().Get(context.Background())
	assert.Empty(t, live.ReleaseID(), "the live release must remain unchanged on validation failure")
}
