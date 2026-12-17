package handlers_test

import (
	"encoding/json"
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

// decodeJSON unmarshals a JSON byte slice into a map[string]any for
// field-level assertions in outbox payload tests.
func decodeJSON(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(data, &m))
	return m
}

// putCompilingRelease seeds a release that has been activated (Received →
// Compiling via AdvanceQueue) and has a production pointer for a second
// project so AssembleManifestSet in HandleCompileResult produces a non-trivial
// manifest_keys list.
func putCompilingRelease(t *testing.T, store *fakeStore, deps *handlers.Deps, releaseID string) {
	t.Helper()
	in := validRelease()
	in.ReleaseID = releaseID
	in.ImageTag = "sha-compile"
	in.CommitSHA = "cafebabe"
	require.NoError(t, handlers.ReceiveCandidate(ctx(t), deps, in))
	require.NoError(t, handlers.AdvanceQueue(ctx(t), deps))

	r, err := store.GetRelease(releaseID)
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusCompiling, r.Status(),
		"putCompilingRelease: release must be in compiling after AdvanceQueue")
}

// anyOutboxWithStream reports whether any outbox entry has the given stream name.
func anyOutboxWithStream(t *testing.T, store *fakeStore, streamName string) bool {
	t.Helper()
	for _, e := range store.OutboxEntries() {
		if e.StreamName == streamName {
			return true
		}
	}
	return false
}

func TestHandleCompileResult_RecordsTheCompilingStageDuration(t *testing.T) {
	d, fakes := newTestDeps(t)
	putCompilingRelease(t, fakes, d, "rel-c-time")
	spy := &stageSpy{}
	d.Telemetry = spy
	d.Clock.(*fakeClock).t = d.Clock.Now().Add(30 * time.Second)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: "rel-c-time", Status: "ok",
	}))

	assert.Equal(t, []stageCall{{"compiling", true, 30 * time.Second}}, spy.calls)
}

func TestHandleCompileResult_OKEmitsReleaseRequested(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-c-ok"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "ok",
	}))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusParsing, r.Status())

	e := lastOutbox(t, fakes)
	assert.Equal(t, streams.ReleaseRequestedV1, e.StreamName)
	p := decodeJSON(t, e.Payload)
	assert.NotEmpty(t, p["manifest_keys"])
	assert.Equal(t, releaseID, p["release_id"])

	var typed struct {
		ReleaseID    string `json:"release_id"`
		ManifestKeys []struct {
			Project string `json:"project"`
			S3URI   string `json:"s3_uri"`
			Kind    string `json:"kind"`
		} `json:"manifest_keys"`
	}
	require.NoError(t, json.Unmarshal(e.Payload, &typed))
	require.NotEmpty(t, typed.ManifestKeys)
	for _, k := range typed.ManifestKeys {
		assert.Equal(t, "dbt", k.Kind, "every dbt entry must carry an explicit kind")
	}

	// compile.requested was the first outbox entry; release.requested is the last.
	assert.True(t, anyOutboxWithStream(t, fakes, streams.CompileRequestedV1),
		"compile.requested must have been emitted by AdvanceQueue")
}

func TestHandleCompileResult_FailedRejects(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-c-fail"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "ref not found",
	}))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "compile_failed", r.FailReason())
	e := findEntry(t, fakes, streams.ReleaseRejectedV1)
	assert.JSONEq(t, string(e.Payload), string(r.RejectionPayload()),
		"the rejection payload stored on the release must match the one emitted on release.rejected:v1")
	p := decodeJSON(t, e.Payload)
	_, hasErrorClass := p["error_class"]
	assert.False(t, hasErrorClass, "error_class has no reader and must not be emitted")
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, fakes, streams.ReleaseCheckFinishedV1)))
}

// TestHandleCompileResult_ParseContainerFailure_RejectsAsParseRehearsalFailed
// verifies that a compile-leg failure attributed to a container of the
// parse-export leg (the export, the rehearsal or the check, in either context)
// is reported as parse_rehearsal_failed, not compile_failed — the failure is
// continuo's parse-export leg, not a dbt SQL error, and must not mislead the
// remediation agent into proposing a model fix.
func TestHandleCompileResult_ParseContainerFailure_RejectsAsParseRehearsalFailed(t *testing.T) {
	for _, container := range []string{"parse-prod", "parse-prod-rehearsal", "parse-prod-check",
		"parse-candidate", "parse-candidate-rehearsal", "parse-candidate-check"} {
		t.Run(container, func(t *testing.T) {
			d, fakes := newTestDeps(t)
			releaseID := "rel-parse-" + container
			putCompilingRelease(t, fakes, d, releaseID)

			in := handlers.HandleCompileResultInput{
				ReleaseID:   releaseID,
				Status:      "failed",
				PerNode:     []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: container}},
				ErrorDetail: "some dbt compile detail that should be overridden",
			}
			require.NoError(t, handlers.HandleCompileResult(ctx(t), d, in))

			r := mustGetRelease(t, fakes, releaseID)
			assert.Equal(t, releasecheck.StatusRejected, r.Status())
			assert.Equal(t, "parse_rehearsal_failed", r.FailReason())

			e := findEntry(t, fakes, streams.ReleaseRejectedV1)
			p := decodeJSON(t, e.Payload)
			assert.Equal(t, "compile", p["stage"])
			assert.Equal(t, "parse_rehearsal_failed", p["reason"])
			detail, _ := p["error_detail"].(string)
			assert.Contains(t, detail, "not a SQL error")
			assert.Contains(t, detail, "env_var()")
		})
	}
}

// TestHandleCompileResult_KeepsEachNodesDuration verifies the time a compile
// Job ran, which compile.completed:v1 carries per node, is stored on the
// node's compile-stage result.
func TestHandleCompileResult_KeepsEachNodesDuration(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-compile-duration"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "ok",
		PerNode:   []handlers.NodeResult{{NodeID: "core", Status: "ok", DurationMS: 3200}},
	}))

	r := mustGetRelease(t, fakes, releaseID)
	require.Len(t, r.PerNodeResults(), 1)
	assert.Equal(t, "compile", r.PerNodeResults()[0].Stage)
	assert.Equal(t, int64(3200), r.PerNodeResults()[0].DurationMS)
}

// TestHandleCompileResult_StageOutFailure_RejectsAsArtifactUploadFailed
// verifies that a compile-leg failure attributed to the worker's stage-out
// step (an output that was not stored) is reported as artifact_upload_failed —
// an internal publication failure, not something any dbt project change can
// fix.
func TestHandleCompileResult_StageOutFailure_RejectsAsArtifactUploadFailed(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-upload"
	putCompilingRelease(t, fakes, d, releaseID)

	in := handlers.HandleCompileResultInput{
		ReleaseID:   releaseID,
		Status:      "failed",
		PerNode:     []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: "stage-out"}},
		ErrorDetail: "some dbt compile detail that should be overridden",
	}
	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, in))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "artifact_upload_failed", r.FailReason())

	e := findEntry(t, fakes, streams.ReleaseRejectedV1)
	p := decodeJSON(t, e.Payload)
	assert.Equal(t, "compile", p["stage"])
	assert.Equal(t, "artifact_upload_failed", p["reason"])
	detail, _ := p["error_detail"].(string)
	assert.Contains(t, detail, "no change to the dbt project will fix this")
}

// A compile whose compile container named compiled_code_unwritten compiled
// the project, and continuo-dbt could not write the compiled code archive:
// continuo's own failure, rejected as artifact_upload_failed, which starts no
// remediation, since no change to the team's code fixes it.
func TestHandleCompileResult_CompiledCodeUnwritten_RejectsAsArtifactUploadFailed(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-unwritten"
	putCompilingRelease(t, fakes, d, releaseID)

	in := handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: "compile",
			FailureReason: pkg_model.FailureReasonCompiledCodeUnwritten}},
	}
	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, in))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "artifact_upload_failed", r.FailReason())
	assert.False(t, pkg_model.RejectReason(r.FailReason()).Healable(), "no remediation tries to change the team's code")

	e := findEntry(t, fakes, streams.ReleaseRejectedV1)
	p := decodeJSON(t, e.Payload)
	assert.Equal(t, "artifact_upload_failed", p["reason"])
	detail, _ := p["error_detail"].(string)
	assert.Contains(t, detail, "compiled code archive")
	assert.Contains(t, detail, "no change to the dbt project will fix this")
}

// compiled_code_unwritten counts only from the compile container, where
// continuo-dbt writes the compiled code archive: a failure of another container
// that names it stays compile_failed.
func TestHandleCompileResult_CompiledCodeUnwrittenFromAnotherContainerIsCompileFailed(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-unwritten-elsewhere"
	putCompilingRelease(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: "compile-extras",
			FailureReason: pkg_model.FailureReasonCompiledCodeUnwritten}},
	}))

	assert.Equal(t, "compile_failed", mustGetRelease(t, fakes, releaseID).FailReason())
}

// TestHandleCompileResult_NoFailedContainer_RejectsAsCompileFailedUnchanged
// verifies that a compile failure with no failed_container (or "compile")
// keeps the plain compile_failed reason and passes through the producer's
// error_detail unchanged.
func TestHandleCompileResult_NoFailedContainer_RejectsAsCompileFailedUnchanged(t *testing.T) {
	for _, container := range []string{"", "compile"} {
		t.Run("failed_container="+container, func(t *testing.T) {
			d, fakes := newTestDeps(t)
			releaseID := "rel-compile-" + container
			if container == "" {
				releaseID = "rel-compile-empty"
			}
			putCompilingRelease(t, fakes, d, releaseID)

			in := handlers.HandleCompileResultInput{
				ReleaseID:   releaseID,
				Status:      "failed",
				PerNode:     []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: container}},
				ErrorDetail: "Compilation Error in model daily_transactions",
			}
			require.NoError(t, handlers.HandleCompileResult(ctx(t), d, in))

			r := mustGetRelease(t, fakes, releaseID)
			assert.Equal(t, releasecheck.StatusRejected, r.Status())
			assert.Equal(t, "compile_failed", r.FailReason())

			e := findEntry(t, fakes, streams.ReleaseRejectedV1)
			p := decodeJSON(t, e.Payload)
			assert.Equal(t, "compile", p["stage"])
			assert.Equal(t, "compile_failed", p["reason"])
			assert.Equal(t, "Compilation Error in model daily_transactions", p["error_detail"])
		})
	}
}

// TestHandleCompileResult_MixedPerNode_PinsFirstMatchDeterminism pins the
// deterministic first-match behaviour of compileRejection for defensive
// handling of a malformed multi-entry per_node payload. In practice the
// compile leg enqueues exactly one compile Deployment per release, and that
// pod's initContainers run sequentially so at most one entry ever carries a
// failed_container; this test only guards against a future/malformed payload
// where more than one entry does, asserting the outcome does not depend on
// iteration order.
func TestHandleCompileResult_MixedPerNode_PinsFirstMatchDeterminism(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-mixed-per-node"
	putCompilingRelease(t, fakes, d, releaseID)

	in := handlers.HandleCompileResultInput{
		ReleaseID: releaseID,
		Status:    "failed",
		PerNode: []handlers.NodeResult{
			{NodeID: "core", Status: "failed", FailedContainer: "parse-candidate"},
			{NodeID: "core", Status: "failed", FailedContainer: "stage-out"},
		},
		ErrorDetail: "some dbt compile detail that should be overridden",
	}
	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, in))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "parse_rehearsal_failed", r.FailReason())

	e := findEntry(t, fakes, streams.ReleaseRejectedV1)
	p := decodeJSON(t, e.Payload)
	assert.Equal(t, "parse_rehearsal_failed", p["reason"])
}

func TestHandleCompileResult_UnknownReleaseDropped(t *testing.T) {
	d, fakes := newTestDeps(t)
	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: "nope", Status: "ok",
	}))
	assert.Equal(t, 0, outboxCount(t, fakes))
}

// TestHandleCompileResult_Failed_EmitsUniformRejected verifies that a compile
// failure emits a release.rejected:v1 outbox payload with the canonical uniform
// shape: stage="compile", reason="compile_failed", repo, commit_sha,
// failing_nodes, and per_node with dbt_log_uri. It also verifies that the
// release aggregate records a compile-stage PerNodeResult with Stage=="compile",
// and that code_bundle_uri is present but empty: a compile-stage rejection
// precedes the parse that produces the code bundle, so the release aggregate
// has never had a URI to carry.
func TestHandleCompileResult_Failed_EmitsUniformRejected(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-1"
	putCompilingRelease(t, fakes, d, releaseID)

	in := handlers.HandleCompileResultInput{
		ReleaseID:   releaseID,
		Status:      "failed",
		PerNode:     []handlers.NodeResult{{NodeID: "core", Status: "failed", DBTLogURI: "s3://c.log"}},
		ErrorDetail: "Compilation Error in model daily_transactions",
	}
	err := handlers.HandleCompileResult(ctx(t), d, in)
	require.NoError(t, err)

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, "compile_failed", r.FailReason())

	// The aggregate must record a per-node compile-stage result.
	require.Len(t, r.PerNodeResults(), 1)
	assert.Equal(t, "compile", r.PerNodeResults()[0].Stage)

	// The outbox payload must match the canonical uniform rejected shape.
	e := findEntry(t, fakes, streams.ReleaseRejectedV1)

	var topLevel map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(e.Payload, &topLevel))

	var stage string
	require.NoError(t, json.Unmarshal(topLevel["stage"], &stage))
	assert.Equal(t, "compile", stage)

	var reason string
	require.NoError(t, json.Unmarshal(topLevel["reason"], &reason))
	assert.Equal(t, "compile_failed", reason)

	var repo string
	require.NoError(t, json.Unmarshal(topLevel["repo"], &repo))
	assert.Equal(t, "acme/demo", repo)

	var commitSHA string
	require.NoError(t, json.Unmarshal(topLevel["commit_sha"], &commitSHA))
	assert.Equal(t, "cafebabe", commitSHA)

	var codeBundleURI string
	require.NoError(t, json.Unmarshal(topLevel["code_bundle_uri"], &codeBundleURI))
	assert.Equal(t, "", codeBundleURI,
		"a compile-stage rejection precedes the parse that produces the code bundle, so the URI must be empty")

	var failingNodes []string
	require.NoError(t, json.Unmarshal(topLevel["failing_nodes"], &failingNodes))
	assert.Equal(t, []string{"core"}, failingNodes)

	var perNode []struct {
		NodeID    string `json:"node_id"`
		Status    string `json:"status"`
		DBTLogURI string `json:"dbt_log_uri"`
	}
	require.NoError(t, json.Unmarshal(topLevel["per_node"], &perNode))
	require.Len(t, perNode, 1)
	assert.Equal(t, "failed", perNode[0].Status)
	assert.Equal(t, "s3://c.log", perNode[0].DBTLogURI)

	// A candidate's terminal decision also emits release_check.finished:v1.
	assert.Equal(t, "rejected", outcomeOf(t, findEntry(t, fakes, streams.ReleaseCheckFinishedV1)))
}

// putCompilingFix mirrors putCompilingRelease but seeds a
// fix's release check instead of a candidate.
func putCompilingFix(t *testing.T, store *fakeStore, deps *handlers.Deps, releaseID string) {
	t.Helper()
	store.SeedRelease(releasecheck.NewFix(releaseID, "svc-a", release.Image{Tag: "sha-compile"}, "rel-1", 1, 1, "", release.ManifestKindDbt, deps.Clock.Now()))
	require.NoError(t, handlers.AdvanceQueue(ctx(t), deps))

	r, err := store.GetRelease(releaseID)
	require.NoError(t, err)
	require.Equal(t, releasecheck.StatusCompiling, r.Status(),
		"putCompilingFix: release must be in compiling after AdvanceQueue")
}

// TestHandleCompileResult_Fix_Failed_NoReleaseRejected_FinishedEmitted
// verifies a fix's compile failure ends the check at Failed,
// emits no release.rejected:v1 at all (a fix's release check failure is never a
// release rejection — Global Constraint), and emits release_check.finished:v1
// with outcome "failed".
func TestHandleCompileResult_Fix_Failed_NoReleaseRejected_FinishedEmitted(t *testing.T) {
	d, fakes := newTestDeps(t)
	releaseID := "rel-verify-compile-fail"
	putCompilingFix(t, fakes, d, releaseID)

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: releaseID, Status: "failed", ErrorDetail: "ref not found",
	}))

	r := mustGetRelease(t, fakes, releaseID)
	assert.Equal(t, releasecheck.StatusFailed, r.Status())
	assert.Equal(t, "compile_failed", r.FailReason())
	assert.Nil(t, r.RejectionPayload(), "a fix's release check stores no rejection payload")

	for _, e := range fakes.OutboxEntries() {
		assert.NotEqual(t, streams.ReleaseRejectedV1, e.StreamName,
			"a fix's compile failure must not be reported as a release rejection")
	}
	assert.Equal(t, "failed", outcomeOf(t, findEntry(t, fakes, streams.ReleaseCheckFinishedV1)))
}

// The compile-ok path requests the manifest load with the image tags the check
// assembled at activation; topology-controller joins exactly these onto the
// candidate topology it writes.
func TestHandleCompileResult_OKReleaseRequestedCarriesAssembledImageTags(t *testing.T) {
	d, fakes := newTestDeps(t)
	fakes.SeedProductionPointer(release.NewProductionPointer("svc-b", "rOld", "s3://continuo/tenants/default/projects/svc-b/rOld/manifest.json", release.Image{Tag: "tag-b"}, release.ManifestKindDbt, time.Unix(0, 0)))
	putCompilingRelease(t, fakes, d, "rel-c-tags")

	require.NoError(t, handlers.HandleCompileResult(ctx(t), d, handlers.HandleCompileResultInput{
		ReleaseID: "rel-c-tags", Status: "ok",
	}))

	e := lastOutbox(t, fakes)
	require.Equal(t, streams.ReleaseRequestedV1, e.StreamName)
	assert.Equal(t, map[string]string{"svc-a": "sha-compile", "svc-b": "tag-b"}, releaseRequestedImageTags(t, e.Payload))
}
