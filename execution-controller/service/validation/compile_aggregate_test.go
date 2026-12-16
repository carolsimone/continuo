package validation_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compileDep builds a terminal compile deployment with the given outcome.
func compileDep(t *testing.T, releaseID, nodeID, outcome string) *model.Deployment {
	t.Helper()
	// Production compile tasks have no candidate schema (compile_requested_handler.go:
	// "Compile tasks have no candidate schema"). CandidateSchema must be empty here
	// to match production reality.
	cmd := command.ValidationDeployTask{
		TenantID:  legTenant,
		ReleaseID: releaseID,
		NodeID:    nodeID,
		JobName:   "compile-" + nodeID,
		NodeType:  "dbt-model",
		ImageTag:  "t",
	}
	dep := model.NewCompileDeployment(cmd, nil, time.Now())
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	require.NoError(t, dep.RecordOutcome(outcome, "", "", "", time.Now()))
	return dep
}

// TestSettleCompileNode_AllOk_EmitsStatusOk pins the critical contract: the
// compile leg emits compile.completed:v1 with the "status" key (NOT
// "aggregate_status") so release-controller's HandleCompileResultInput, which
// decodes Status under json:"status", reads "ok" — a successful compile must not
// decode to "" and be wrongly rejected.
func TestSettleCompileNode_AllOk_EmitsStatusOk(t *testing.T) {
	dep := compileDep(t, "rel", "compile.svc", "ok")
	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.SettleCompileNodeTerminal(
		context.Background(), depRepo, outboxRepo, aggRepo,
		legCheck("rel"), "compile.svc", "ok", time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last, "expected a compile.completed:v1 outbox entry")
	assert.Equal(t, streams.CompileCompletedV1, outboxRepo.last.StreamName)
	assert.Equal(t, "compile_completed", outboxRepo.last.EventType)
	assert.Contains(t, string(outboxRepo.last.Payload), `"status":"ok"`,
		"compile payload MUST use the \"status\" key release-controller reads")
	assert.NotContains(t, string(outboxRepo.last.Payload), `"aggregate_status"`,
		"compile payload MUST NOT use \"aggregate_status\" (release-controller can't read it)")
	assert.Contains(t, string(outboxRepo.last.Payload), `"release_id":"rel"`)
	// Compile tasks have no candidate schema — the emitted payload must reflect that.
	assert.NotContains(t, string(outboxRepo.last.Payload), `"candidate_schema":"_candidate_`,
		"compile payload must not carry a candidate schema (compile has no candidate schema)")
}

// TestSettleCompileNode_Failed_EmitsStatusFailed verifies a failed compile node
// emits status "failed" under the same "status" key.
func TestSettleCompileNode_Failed_EmitsStatusFailed(t *testing.T) {
	dep := compileDep(t, "rel", "compile.svc", "failed")
	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.SettleCompileNodeTerminal(
		context.Background(), depRepo, outboxRepo, aggRepo,
		legCheck("rel"), "compile.svc", "failed", time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last)
	assert.Equal(t, streams.CompileCompletedV1, outboxRepo.last.StreamName)
	assert.Contains(t, string(outboxRepo.last.Payload), `"status":"failed"`)
}

// TestSettleCompileNode_FailedWithContainer_IncludesFailedContainer verifies
// the per-node compile.completed:v1 entry carries "failed_container" when the
// settled compile deployment recorded one — release-controller reads this key
// to attribute the failure to a specific pod container.
func TestSettleCompileNode_FailedWithContainer_IncludesFailedContainer(t *testing.T) {
	cmd := command.ValidationDeployTask{
		TenantID:  legTenant,
		ReleaseID: "rel", NodeID: "compile.svc", JobName: "compile-compile.svc",
		NodeType: "dbt-model", ImageTag: "t",
	}
	dep := model.NewCompileDeployment(cmd, nil, time.Now())
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	require.NoError(t, dep.RecordOutcome("failed", "", "", "parse-prod", time.Now()))

	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.SettleCompileNodeTerminal(
		context.Background(), depRepo, outboxRepo, aggRepo,
		legCheck("rel"), "compile.svc", "failed", time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last)
	assert.Contains(t, string(outboxRepo.last.Payload), `"failed_container":"parse-prod"`)
}

// A compile whose compile container named why it failed on its termination
// message carries that reason beside the failed container in its per_node
// entry, which release-controller reads to tell continuo's own failure from
// the project's; a failure whose container named no reason carries none.
func TestSettleCompileNode_CarriesTheReasonTheFailedContainerNamed(t *testing.T) {
	for msg, want := range map[string]map[string]any{
		"compiled_code_unwritten: cannot write the compiled code archive /compile-target/compiled-code.tar: disk full": {
			"failed_container": "compile", "failure_reason": "compiled_code_unwritten"},
		"Compilation Error in model fct_orders": {"failed_container": "compile"},
	} {
		cmd := command.ValidationDeployTask{TenantID: legTenant, ReleaseID: "rel", NodeID: "compile.svc", JobName: "compile-compile.svc", ImageTag: "t"}
		dep := model.NewCompileDeployment(cmd, nil, time.Now())
		require.NoError(t, dep.Reserve())
		require.NoError(t, handToWorker(dep, time.Now()))
		_, err := dep.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:c1", Containers: []model.ContainerEnd{
			{Name: "mask-setup", Init: true, Terminated: true},
			{Name: "compile", Init: true, Terminated: true, ExitCode: 3, Message: msg},
			{Name: "compile-extras"}}})
		require.NoError(t, err)
		require.NoError(t, dep.RecordOutcome("failed", "", "", dep.Facts().FailedContainer, time.Now()))
		outboxRepo := &captureOutbox{}

		err = validation.SettleCompileNodeTerminal(context.Background(), &fakeDepRepo{results: []*model.Deployment{dep}}, outboxRepo,
			&fakeAggRepo{won: true}, legCheck("rel"), "compile.svc", "failed", time.Now())

		require.NoError(t, err)
		require.NotNil(t, outboxRepo.last)
		var event struct {
			Payload struct {
				PerNode []map[string]any `json:"per_node"`
			} `json:"payload"`
		}
		require.NoError(t, json.Unmarshal(outboxRepo.last.Payload, &event))
		require.Len(t, event.Payload.PerNode, 1)
		node := event.Payload.PerNode[0]
		assert.Equal(t, want["failed_container"], node["failed_container"], msg)
		assert.Equal(t, want["failure_reason"], node["failure_reason"], msg)
		_, carries := node["failure_reason"]
		assert.Equal(t, want["failure_reason"] != nil, carries, "%s: a failure whose container named no reason carries none", msg)
	}
}

// TestSettleCompileNode_AllOk_OmitsFailedContainer verifies a successful
// compile node's per-node entry omits the failed_container key entirely
// (compileDep records "" via RecordOutcome, matching the ok-outcome wire path).
func TestSettleCompileNode_AllOk_OmitsFailedContainer(t *testing.T) {
	dep := compileDep(t, "rel", "compile.svc", "ok")
	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.SettleCompileNodeTerminal(
		context.Background(), depRepo, outboxRepo, aggRepo,
		legCheck("rel"), "compile.svc", "ok", time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last)
	assert.NotContains(t, string(outboxRepo.last.Payload), "failed_container",
		"ok outcome must omit failed_container")
}

// TestSettleCompileNode_CarriesTheNodesRunDuration verifies the per-node
// compile.completed:v1 entry carries the time from the compile Job's creation
// to its recorded outcome, in whole milliseconds.
func TestSettleCompileNode_CarriesTheNodesRunDuration(t *testing.T) {
	t0 := time.Date(2026, 11, 10, 9, 0, 0, 0, time.UTC)
	cmd := command.ValidationDeployTask{
		TenantID:  legTenant,
		ReleaseID: "rel", NodeID: "compile.svc", JobName: "compile-compile.svc",
		NodeType: "dbt-model", ImageTag: "t",
	}
	dep := model.NewCompileDeployment(cmd, nil, t0)
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, t0))
	require.NoError(t, dep.RecordOutcome("ok", "", "", "", t0.Add(2500*time.Millisecond+400*time.Microsecond)))

	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}

	require.NoError(t, validation.SettleCompileNodeTerminal(
		context.Background(), depRepo, outboxRepo, &fakeAggRepo{won: true},
		legCheck("rel"), "compile.svc", "ok", time.Now()))

	require.NotNil(t, outboxRepo.last)
	perNode := perNodeOf(t, legResultBody(t, outboxRepo.last))
	require.Len(t, perNode, 1)
	assert.Equal(t, float64(2500), perNode[0]["duration_ms"], "whole milliseconds, the sub-millisecond rest dropped")
}

// TestCompileAggregate_UsesDistinctNamespace asserts the compile dedup namespace
// is distinct from both the validation and seed-build namespaces so the three
// legs of one release derive independent outbox aggregate_ids.
func TestCompileAggregate_UsesDistinctNamespace(t *testing.T) {
	assert.NotEqual(t, validation.DedupNamespace, validation.CompileDedupNamespace,
		"compile namespace must differ from validation namespace")
	assert.NotEqual(t, validation.SeedBuildDedupNamespace, validation.CompileDedupNamespace,
		"compile namespace must differ from seed-build namespace")
}

// TestCompileAggregate_ScopedToMode asserts the compile aggregate counts and
// lists ONLY ModeCompile rows: a co-existing ModeValidation / ModeSeedBuild row
// for the same release must not affect the compile aggregate, and the compile
// row must not leak into the other legs.
func TestCompileAggregate_ScopedToMode(t *testing.T) {
	compileOk := compileDep(t, "rel", "compile.svc", "ok")
	valRow := validationDepForMode(t, "rel", "node.x", "failed")
	seedRow := seedBuildDep(t, "rel", "seed.a", "failed")

	repo := &modeScopedDepRepo{
		byMode: map[model.Mode][]*model.Deployment{
			model.ModeCompile:    {compileOk},
			model.ModeValidation: {valRow},
			model.ModeSeedBuild:  {seedRow},
		},
	}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	// Compile leg: only the compile row counts -> status ok despite the failed
	// validation and seed-build rows for the same release.
	err := validation.SettleCompileNodeTerminal(
		context.Background(), repo, outboxRepo, aggRepo,
		legCheck("rel"), "compile.svc", "ok", time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last)
	assert.Equal(t, streams.CompileCompletedV1, outboxRepo.last.StreamName)
	assert.Contains(t, string(outboxRepo.last.Payload), `"status":"ok"`,
		"compile aggregate must ignore the failed ModeValidation/ModeSeedBuild rows")
	assert.NotContains(t, string(outboxRepo.last.Payload), "node.x",
		"validation node must not leak into compile per_node")
	assert.NotContains(t, string(outboxRepo.last.Payload), "seed.a",
		"seed node must not leak into compile per_node")

	// Validation leg: only the validation row counts -> the failed row makes the
	// validation aggregate failed, unaffected by the ok compile row.
	outbox2 := &captureOutbox{}
	err = validation.EmitValidationAggregateIfComplete(
		context.Background(), repo, outbox2, &fakeAggRepo{won: true},
		validation.DedupNamespace, legCheck("rel"), time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outbox2.last)
	assert.Equal(t, streams.ValidationResultV1, outbox2.last.StreamName)
	assert.NotContains(t, string(outbox2.last.Payload), "compile.svc",
		"compile node must not leak into validation per_node_results")
}

func (r *modeScopedDepRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *modeScopedDepRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *modeScopedDepRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *modeScopedDepRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *modeScopedDepRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *modeScopedDepRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}
