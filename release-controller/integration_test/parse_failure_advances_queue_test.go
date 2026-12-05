//go:build integration

package integration_test

import (
	"context"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Regression for parse-rejection queue-advance fix: a failed parse must unblock
// the next queued candidate by advancing the queue after the rejection is
// committed. Without this, queued releases stay in StatusReceived indefinitely
// because no kind=complete validation terminal (on validation.result:v1) ever arrives for a rejected release.
func TestIntegration_ParseRejection_AdvancesQueuedRelease(t *testing.T) {
	_, deps, db := setup(t)
	defer db.Close()

	// Post two candidates.
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, handlers.ReceiveCandidateInput{
		Project: "service-1", ReleaseID: "rA", ImageTag: "sha-rA", ImageDigest: testImageDigest,
		Repo: "acme/demo", CommitSHA: "deadbeefcafe1234",
	}))
	require.NoError(t, handlers.ReceiveCandidate(context.Background(), deps, handlers.ReceiveCandidateInput{
		Project: "service-1", ReleaseID: "rB", ImageTag: "sha-rB", ImageDigest: testImageDigest,
		Repo: "acme/demo", CommitSHA: "deadbeefcafe1234",
	}))

	// Advance: rA becomes Compiling; rB stays Received.
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))

	// Drive rA through the compile leg to Parsing: a topology-controller parse
	// result only ever arrives for a release that reached Parsing (release.requested:v1
	// is emitted from HandleCompileResult's ok path), so simulating a parse
	// failure must start from that same state.
	require.NoError(t, handlers.HandleCompileResult(context.Background(), deps, handlers.HandleCompileResultInput{
		ReleaseID: "rA", Status: "ok",
	}))

	// Simulate a failed parse for rA.
	require.NoError(t, handlers.HandleParsedManifest(context.Background(), deps, handlers.HandleParsedManifestInput{
		ReleaseID: "rA", Status: "failed", FailureKind: pkg_model.ParseFailureKindInvalidSQL, Detail: "bad SQL",
	}))

	// The Redis binding calls AdvanceQueue after each parse result; simulate the same.
	require.NoError(t, handlers.AdvanceQueue(context.Background(), deps))

	// rA must be Rejected; rB must now be Compiling (queue unblocked — Compiling
	// is where AdvanceQueue lands a newly-activated release since the compile leg).
	rA, _ := deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rA")
	rB, _ := deps.NewUoW().ReleaseCheckRepo().Get(context.Background(), "rB")
	assert.Equal(t, releasecheck.StatusRejected, rA.Status())
	assert.Equal(t, releasecheck.StatusCompiling, rB.Status())
}
