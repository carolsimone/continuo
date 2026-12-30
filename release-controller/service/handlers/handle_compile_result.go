package handlers

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/pkg/compileleg"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
)

// HandleCompileResultInput carries the aggregated compile outcome from
// execution-controller (compile.completed:v1).
type HandleCompileResultInput struct {
	ReleaseID   string
	Status      string // "ok" | "failed"
	PerNode     []NodeResult
	ErrorDetail string
	// RecipeRefused says the worker refused the compile's recipe before its
	// Job ran, by a rule of its own settings; ErrorDetail then carries the
	// worker's sentence.
	RecipeRefused bool
	// JobOutOfMemory says a container of the compile Job was killed at its
	// memory limit; ErrorDetail then carries the worker's sentence.
	JobOutOfMemory bool
}

// settingReason is the reject reason of a leg one of whose Jobs failed for a
// setting of the worker, which no change to the release's code fixes: the worker
// refused its recipe, or a container of it was killed at its memory limit. The
// leg's error_detail then carries the worker's sentence, which names the setting.
// It is false for every other leg.
func settingReason(recipeRefused, jobOutOfMemory bool) (pkg_model.RejectReason, bool) {
	switch {
	case recipeRefused:
		return pkg_model.RejectReasonRecipeRefused, true
	case jobOutOfMemory:
		return pkg_model.RejectReasonJobOutOfMemory, true
	}
	return "", false
}

// compileRejection derives the reject reason and the operator/remediation-facing
// detail from the per-node failed_container attribution, read against the
// container names pkg/compileleg declares for the compile Job, and the
// failure_reason the failed container named. The containers of the
// parse-export leg (the export, the rehearsal and the check of each context),
// the steps that move the Job's files (the worker's stage-in and stage-out,
// the copy of continuo-dbt into the pod, and the upload container of a
// compile Job an earlier version created before the upgrade,
// compileleg.IsFileStep) and continuo-dbt's archive step in the compile
// container (compiled_code_unwritten, counted only from that container) are
// continuo's own steps — their failures must never be presented as dbt SQL
// errors, or the remediation agent is misled into proposing a model fix for a
// problem no model change can solve. A compile container that named no reason
// failed on the project's own code: compile_failed.
//
// The compile leg enqueues exactly one compile Deployment per release (one
// node, named for the project), and that pod's initContainers run
// sequentially — the first failure terminates the pod, so no later container
// runs. A compile pod therefore reports at most one failed
// container, so perNode carries at most one entry with FailedContainer set;
// this loop returning on the first match is not order-dependent in practice.
// The iteration remains defensive for malformed or future multi-entry
// payloads.
func compileRejection(perNode []NodeResult) (reason pkg_model.RejectReason, detail string) {
	for _, n := range perNode {
		switch {
		case compileleg.IsParseContainer(n.FailedContainer):
			return pkg_model.RejectReasonParseRehearsalFailed,
				"the project re-parses under run-pod conditions — typically an env_var() read at parse time whose value differs between compile and run pods, or partial parse disabled in the project (flags: partial_parse: false / --no-partial-parse); this is not a SQL error"
		case compileleg.IsFileStep(n.FailedContainer):
			return pkg_model.RejectReasonArtifactUploadFailed,
				"continuo could not move the compile Job's files (the worker's stage-in or stage-out step, the copy of continuo-dbt into the pod, or the upload container); no change to the dbt project will fix this"
		case n.FailedContainer == compileleg.CompileContainer && n.FailureReason == pkg_model.FailureReasonCompiledCodeUnwritten:
			return pkg_model.RejectReasonArtifactUploadFailed,
				"dbt compiled the project, and continuo-dbt could not write the compiled code archive from its manifest; no change to the dbt project will fix this"
		}
	}
	return pkg_model.RejectReasonCompileFailed, ""
}

// HandleCompileResult advances a Compiling release once the dbt compile job
// finishes.
//
// ok path: TransitionFromCompiling (Compiling→Parsing), re-assembles the
// manifest-key set from the production pointers, emits release.requested:v1
// with manifest_keys.
//
// failed path: Fail with a reason derived from the per-node failed_container
// attribution (compile_failed, parse_rehearsal_failed, or
// artifact_upload_failed — see compileRejection), or the setting that stopped
// the Job (settingReason). A candidate emits
// release.rejected:v1; a check of either kind emits release_check.finished:v1.
//
// unknown release: drops the message (ack).
func HandleCompileResult(ctx context.Context, d *Deps, in HandleCompileResultInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	r, err := u.ReleaseCheckRepo().Get(ctx, in.ReleaseID)
	if err != nil {
		return fmt.Errorf("get release: %w", err)
	}
	if r == nil {
		d.Logger.Warn("compile result for unknown release; dropping", "release_id", in.ReleaseID)
		return nil
	}

	now := d.Clock.Now()

	// Build per-node results and derive the failing set for both branches.
	results, failing := stageResults(in.PerNode)

	if in.Status != "ok" {
		if len(in.PerNode) == 0 {
			// A failed compile with no per-node detail (e.g. a producer that
			// predates per-node compile results) still rejects the release, but
			// carries nothing for the remediation classifier to act on.
			d.Logger.Warn("compile failed with no per-node results; release rejected without a remediation trigger",
				"release_id", in.ReleaseID)
		}
		reason, errorDetail := compileRejection(in.PerNode)
		if setting, ok := settingReason(in.RecipeRefused, in.JobOutOfMemory); ok {
			// Whatever step the Job stopped at, a setting stopped it.
			reason, errorDetail = setting, in.ErrorDetail
		}
		if errorDetail == "" {
			errorDetail = in.ErrorDetail
		}
		if errorDetail == "" {
			// No pod container to blame and no text from the producer: name what
			// failed to compile. The compile leg runs before any topology exists,
			// so the nodes (one per project) carry no project of their own.
			errorDetail = release.SummarizeCompileFailure(failedNodes(failing, nil))
		}

		r.RecordStageResults("compile", results)
		if err := r.Fail(string(reason), errorDetail, failing, now); err != nil {
			return fmt.Errorf("transition to rejected: %w", err)
		}

		perNode := make([]ports.RejectedNode, len(in.PerNode))
		for i, n := range in.PerNode {
			perNode[i] = ports.RejectedNode{
				NodeID:        n.NodeID,
				Status:        n.Status,
				DBTLogURI:     n.DBTLogURI,
				RunResultsURI: n.RunResultsURI,
			}
		}

		payload, err := d.Rejections.Encode(ports.ReleaseRejection{
			Shape:         ports.RejectionShapeCompile,
			ReleaseID:     in.ReleaseID,
			Reason:        reason,
			ErrorDetail:   errorDetail,
			FailingNodes:  failing,
			PerNode:       perNode,
			Repo:          r.Repo(),
			CommitSHA:     r.CommitSHA(),
			CodeBundleURI: r.CodeBundleURI(),
		})
		if err != nil {
			return fmt.Errorf("encode rejection: %w", err)
		}

		if err := emitReleaseRejected(ctx, u, r, payload); err != nil {
			return err
		}
		if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
			return fmt.Errorf("save release: %w", err)
		}
		if err := enqueueCheckFinished(ctx, u, r, now); err != nil {
			return err
		}
		if err := u.Commit(); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
		d.Telemetry.ReleaseCompileCompleted(ctx, in.ReleaseID, false, r.StageDuration(releasecheck.StatusCompiling))
		recordTerminalTelemetry(ctx, d, r, 0)
		return nil
	}

	// ok path: Compiling → Parsing, re-read the production pointers, emit release.requested.
	// Record compile results on the ok path too so the UI can surface
	// "Compilation: success" for each project unit.
	r.RecordStageResults("compile", results)
	if err := r.TransitionFromCompiling(now); err != nil {
		return fmt.Errorf("transition from compiling: %w", err)
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}

	// Re-read the production pointers so the manifest-key set reflects any promotions
	// that happened while this release was compiling — same "read live state when
	// proceeding" rationale as AdvanceQueue.
	pointers, err := u.ProductionPointerRepo().List(ctx)
	if err != nil {
		return fmt.Errorf("list production pointers: %w", err)
	}
	set := assembleFor(ctx, u, d.Logger, r, pointers, d.Bucket)

	// The images are the check's own, assembled at activation, not set.Images:
	// no promotion can have moved a pointer while this check held the queue's
	// single active slot.
	if err := emitReleaseRequested(ctx, u, r, set.ManifestKeys); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	d.Telemetry.ReleaseCompileCompleted(ctx, in.ReleaseID, true, r.StageDuration(releasecheck.StatusCompiling))
	d.Telemetry.ReleaseParseRequested(ctx, in.ReleaseID)
	return nil
}
