package handlers_test

import (
	"context"
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/compileleg"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// killedSentence is the worker's sentence for a Job killed at its memory limit,
// as a leg result carries it in error_detail.
const killedSentence = "the compile Job of project core was killed at its memory limit of 2Gi; an admin can raise it (worker.projectJobSizes)"

// requireOutOfMemory checks that the check of the id was rejected
// job_out_of_memory with detail, and that remediation is told so: no change to
// the release's code raises a limit, so it makes no model call.
func requireOutOfMemory(t *testing.T, r *releasecheck.Check, payload map[string]any, detail string) {
	t.Helper()
	assert.Equal(t, releasecheck.StatusRejected, r.Status())
	assert.Equal(t, string(pkg_model.RejectReasonJobOutOfMemory), r.FailReason())
	assert.Equal(t, detail, r.FailDetail())
	assert.Equal(t, "job_out_of_memory", payload["reason"])
	assert.False(t, pkg_model.RejectReasonJobOutOfMemory.Healable())
}

// A compile killed at its memory limit is rejected with the worker's sentence,
// whichever container was killed: a killed export or rehearsal is no project
// that does not re-parse, and a killed file step no storage failure.
func TestHandleCompileResult_AJobKilledForMemoryNamesTheLimitAndTheSetting(t *testing.T) {
	for _, container := range []string{compileleg.CompileContainer, compileleg.RehearsalContainer(compileleg.Candidate), compileleg.StageOutContainer, ""} {
		t.Run(container, func(t *testing.T) {
			deps, store := newTestDeps(t)
			const id = "rel-compile-killed"
			putCompilingRelease(t, store, deps, id)

			require.NoError(t, handlers.HandleCompileResult(ctx(t), deps, handlers.HandleCompileResultInput{
				ReleaseID: id, Status: "failed", ErrorDetail: killedSentence, JobOutOfMemory: true,
				PerNode: []handlers.NodeResult{{NodeID: "core", Status: "failed", FailedContainer: container}},
			}))

			payload := decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload)
			requireOutOfMemory(t, mustGetRelease(t, store, id), payload, killedSentence)
			assert.Equal(t, killedSentence, payload["error_detail"])
		})
	}
}

// A seed build one of whose seeds, or whose schema Job, was killed at its memory
// limit is rejected with the worker's sentence.
func TestHandleSeedBuildResult_AJobKilledForMemoryNamesTheLimitAndTheSetting(t *testing.T) {
	for name, schema := range map[string]bool{"a seed's Job": false, "the schema Job": true} {
		t.Run(name, func(t *testing.T) {
			deps, store := newTestDeps(t)
			const id = "rel-seed-killed"
			putSeedBuildingRelease(t, store, deps, id, topoSeedsWithFilePath())

			require.NoError(t, handlers.HandleSeedBuildResult(ctx(t), deps, handlers.HandleSeedBuildResultInput{
				ReleaseID: id, Status: "failed", ErrorDetail: killedSentence, JobOutOfMemory: true, CandidateSchemaNotCreated: schema,
				PerNode: []handlers.NodeResult{{NodeID: "analytics.seed_fx_rates_eur", Status: "failed"}},
			}))

			requireOutOfMemory(t, mustGetRelease(t, store, id),
				decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload), killedSentence)
		})
	}
}

// A table check whose Job was killed at its memory limit is rejected with the
// worker's sentence, not as a warehouse that could not be asked.
func TestHandleTableCheckResult_AJobKilledForMemoryNamesTheLimitAndTheSetting(t *testing.T) {
	deps, store := parsedThreeProjectChain(t)
	in := answer()
	in.Status, in.ErrorDetail, in.JobOutOfMemory = "failed", killedSentence, true
	in.Projects[1] = handlers.ProjectTableCheck{Project: "other", Status: "failed", ErrorDetail: killedSentence}

	require.NoError(t, handlers.HandleTableCheckResult(context.Background(), deps, in))

	r, err := store.GetRelease("rTC")
	require.NoError(t, err)
	requireOutOfMemory(t, r, decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload), killedSentence)
}

// A validation one of whose nodes was killed at its memory limit is rejected
// with the summary of the failed nodes and then the worker's sentence; one whose
// schema Job was killed ran no node, so the sentence is the whole detail.
func TestHandleValidationResult_AJobKilledForMemoryNamesTheLimitAndTheSetting(t *testing.T) {
	deps, store := seedToValidating(t, "rKilled")
	seedValidationNodes(t, deps, "rKilled", []handlers.NodeResult{{NodeID: "a", Status: "failed"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rKilled", AggregateStatus: "failed", ErrorDetail: killedSentence, JobOutOfMemory: true,
	}))
	r, err := store.GetRelease("rKilled")
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(r.FailDetail(), "; "+killedSentence), "detail %q ends with the worker's sentence", r.FailDetail())
	requireOutOfMemory(t, r, decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload), r.FailDetail())

	deps, store = seedToValidating(t, "rSchemaKilled")
	seedValidationNodes(t, deps, "rSchemaKilled", []handlers.NodeResult{{NodeID: "a", Status: "skipped"}})
	require.NoError(t, handlers.HandleValidationResult(context.Background(), deps, handlers.HandleValidationResultInput{
		ReleaseID: "rSchemaKilled", AggregateStatus: "failed", ErrorDetail: killedSentence, JobOutOfMemory: true, CandidateSchemaNotCreated: true,
	}))
	r, err = store.GetRelease("rSchemaKilled")
	require.NoError(t, err)
	requireOutOfMemory(t, r, decodeJSON(t, findEntry(t, store, streams.ReleaseRejectedV1).Payload), killedSentence)
}
