package handlers

import (
	"context"
	"fmt"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
)

// HandleValidationResultInput carries the terminal validation decision (the
// kind=complete message on validation.result:v1) with every node's result.
// Each result also travels on the same stream as a kind=node message of its
// own, which shows it while the leg still runs.
type HandleValidationResultInput struct {
	ReleaseID       string `json:"release_id"`
	AggregateStatus string `json:"aggregate_status"`
	// PerNode holds the result of every node of the leg, by node id. It is
	// absent from a message of an execution-controller that does not send it.
	PerNode []NodeValidationResultInput `json:"per_node"`
	// CandidateSchemaNotCreated is true when no node ran because the
	// candidate schema could not be created; ErrorDetail then carries the
	// schema Job's message. RecipeRefused is true when the worker refused the
	// recipe of a node's Job, or of the schema Job (with
	// CandidateSchemaNotCreated), before it ran, by a rule of its own
	// settings, and JobOutOfMemory when a container of such a Job was killed at
	// its memory limit; ErrorDetail then carries the worker's sentence. Both
	// decide the reason over CandidateSchemaNotCreated.
	CandidateSchemaNotCreated bool   `json:"candidate_schema_not_created,omitempty"`
	RecipeRefused             bool   `json:"recipe_refused,omitempty"`
	JobOutOfMemory            bool   `json:"job_out_of_memory,omitempty"`
	ErrorDetail               string `json:"error_detail,omitempty"`
}

// HandleValidationResult decides the terminal outcome of a release's validation
// leg and records its nodes' results.
//
// The kind=complete message alone ends the release: aggregate_status, which
// execution-controller computed from every node's terminal outcome, and every
// node's result, which takes the place of what the nodes' own messages
// projected. A node's own message can arrive after it, when the message's outbox
// row or its handling waited out a retry, or not at all, and changes nothing
// then. So the order of the messages does not matter, and no completeness
// barrier is needed.
//
// A message without per_node leaves the results projected so far. A node absent
// from them has sent no message yet, or never will: the decision then stands on
// aggregate_status and logs the missing nodes rather than blocking.
//
// If every present validation node passed and the aggregate status is ok: a
// candidate promotes to production (becomes the live release, upserts the
// changed project's production pointer, emits release.promoted:v1) and a
// fix's release check passes without touching either. Otherwise a candidate rejects
// and emits release.rejected:v1, while a fix's release check fails and emits no
// release event. A check of either kind, on either outcome, emits
// release_check.finished:v1.
func HandleValidationResult(ctx context.Context, d *Deps, in HandleValidationResultInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	// Take the release-queue advisory lock before the check row is loaded FOR
	// UPDATE below. A promotion holds both locks, and every transaction that
	// takes both must take the advisory lock first so the global
	// advisory→check-row order holds and the cross-process wait-for graph stays
	// acyclic (no deadlock). Acquiring it here serializes the whole
	// validation-result handler under the queue lock, which is acceptable: it
	// already serializes at promotion, validation results are low-throughput and
	// single-consumer, and a consistent lock order beats the narrow concurrency.
	if err := u.LockReleaseQueue(ctx); err != nil {
		return fmt.Errorf("lock release queue: %w", err)
	}

	r, err := u.ReleaseCheckRepo().Load(ctx, in.ReleaseID) // FOR UPDATE: serialize against per-node upserts
	if err != nil {
		return fmt.Errorf("load release: %w", err)
	}
	if r == nil {
		// The release referenced by this result no longer exists (e.g. it was
		// pruned, or this is a stale/duplicate message reclaimed from a previous
		// consumer for a release that was deleted). There is nothing to promote
		// or reject; ack and drop rather than dereference a nil aggregate.
		d.Logger.Warn("validation result for unknown release; dropping",
			"release_id", in.ReleaseID)
		return nil
	}

	now := d.Clock.Now()

	if in.PerNode != nil {
		// Each result's node type is stamped from the candidate topology, as
		// HandleNodeValidationResult does.
		topo, err := candidateTopology(ctx, d, r)
		if err != nil {
			return err
		}
		nodes := topo.ByID()
		results := make([]releasecheck.NodeValidationResult, len(in.PerNode))
		for i, n := range in.PerNode {
			results[i] = n.result(nodes[n.NodeID].NodeType)
		}
		r.RecordValidationResults(results)
	}

	stored := map[string]releasecheck.NodeValidationResult{}
	for _, n := range r.PerNodeResults() {
		if n.Stage == "validation" {
			stored[n.NodeID] = n
		}
	}

	// A node can only be absent when the message has no per_node and the node's
	// own message has not arrived. Do not block
	// or treat it as failing: log the gap and decide from the authoritative
	// aggregate_status, which reflects that node's real outcome.
	var missing []string
	for _, id := range r.ValidationNodeIDs() {
		if _, ok := stored[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		d.Logger.Warn("deciding from aggregate_status; per-node audit missing nodes",
			"release_id", in.ReleaseID, "missing", missing)
	}

	// Only flag nodes that ARE present and non-ok. A missing node
	// has an absent/zero status; treating that as non-ok
	// would wrongly reject a good release when aggregate_status == "ok". With this
	// guard, missing nodes neither block nor fail, and the decision rests on the
	// aggregate. In the normal complete case every ValidationNodeID is present.
	var failing []string
	for _, id := range r.ValidationNodeIDs() {
		if n, ok := stored[id]; ok && n.Status != release.NodeStatusOK {
			failing = append(failing, id)
		}
	}

	aggregateOK := in.AggregateStatus == "ok"
	if len(failing) > 0 || !aggregateOK {
		return handleValidationFailed(ctx, d, u, r, in, failing, now)
	}
	return handleValidationOK(ctx, d, u, r, in, now)
}

// finishFix ends a fix's release check that every leg passed: it
// passes, saves, and announces the terminal decision. It never reads or
// writes the live release or a production pointer and emits no release event.
func finishFix(ctx context.Context, u uow.UnitOfWork, r *releasecheck.Check, now time.Time) error {
	if err := r.Pass(now); err != nil {
		return fmt.Errorf("pass fix's release check %s: %w", r.ID(), err)
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save fix's release check %s: %w", r.ID(), err)
	}
	return enqueueCheckFinished(ctx, u, r, now)
}

// concludeValidated ends a check whose validation set passed (or was empty): a
// candidate is promoted to production, a fix's release check passes.
func concludeValidated(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, now time.Time) error {
	if r.Kind() == releasecheck.KindFix {
		return finishFix(ctx, u, r, now)
	}
	return promoteToProduction(ctx, d, u, r, now)
}

// promoteToProduction applies the promotion effects shared by the
// validation-passed path and the nothing-to-validate short-circuit: it takes
// the next promotion seq, makes this release, with its candidate topology
// artifact, the live release under that seq, upserts the changed project's
// production pointer, transitions the release to Promoted, persists it, and
// writes the release.promoted:v1 and release_check.finished:v1 outbox rows. The
// caller owns Begin/Commit and any telemetry. The release must already hold
// its candidate topology (i.e. be in Validating) and be a candidate — call
// concludeValidated instead when the check's kind is unknown to the caller.
func promoteToProduction(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, now time.Time) error {
	releaseID := r.ID()
	ref := r.CandidateTopologyRef()

	// Hold the release-queue lock across the live release's read, the seq
	// allocation and the live release's move, so a concurrent announce or
	// re-announce cannot read the live release, take a higher seq and clobber
	// this promotion between those steps. Every holder takes this lock before
	// reading the live release, so the order is consistent. This keeps promoteToProduction
	// correct for every caller; a caller that loads a check row FOR UPDATE first
	// (HandleValidationResult) takes this lock immediately after Begin, and this
	// re-acquisition in the same transaction is a no-op (pg_advisory_xact_lock
	// taken twice in one tx simply succeeds).
	if err := u.LockReleaseQueue(ctx); err != nil {
		return fmt.Errorf("lock release queue: %w", err)
	}

	live, err := u.LiveReleaseRepo().Get(ctx)
	if err != nil {
		return fmt.Errorf("get live release: %w", err)
	}
	// Computed against the production topology BEFORE live.Update replaces it.
	changed, err := changedSincePromotion(ctx, d, r, live)
	if err != nil {
		return err
	}

	seq, err := u.PromotionSequenceRepo().Next(ctx)
	if err != nil {
		return fmt.Errorf("take promotion seq: %w", err)
	}
	if err := live.Update(releaseID, ref, seq, now); err != nil {
		return fmt.Errorf("move live release: %w", err)
	}
	if err := u.LiveReleaseRepo().Upsert(ctx, live); err != nil {
		return fmt.Errorf("upsert live release: %w", err)
	}

	// Upsert the changed project's production pointer so future releases can
	// assemble this project's manifest key at their AdvanceQueue step.
	changedProject := r.ChangedProject()
	pointer := release.NewProductionPointer(
		changedProject,
		releaseID,
		CanonicalManifestKey(d.Bucket, releaseTenant, changedProject, releaseID, r.ManifestKind()),
		r.Image(changedProject),
		r.ManifestKind(),
		now,
	)

	if err := u.ProductionPointerRepo().Upsert(ctx, pointer); err != nil {
		return fmt.Errorf("upsert production pointer: %w", err)
	}

	if err := r.Promote(now); err != nil {
		return fmt.Errorf("transition to promoted: %w", err)
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}

	if err := enqueueReleasePromoted(ctx, u, events.ReleasePromoted{
		ReleaseID:            releaseID,
		PromotedAt:           now.UTC(),
		PromotionSeq:         seq,
		TopologyURI:          ref.URI,
		TopologySHA256:       ref.SHA256,
		ChangedNodeIDs:       changed,
		CandidateSchema:      CandidateSchemaFor(releaseID),
		CodeBundleURI:        r.CodeBundleURI(),
		Repo:                 r.Repo(),
		CommitSHA:            r.CommitSHA(),
		Bootstrap:            r.IsBootstrap(),
		Rebaseline:           r.IsRebaseline(),
		ContractBundleURI:    r.CandidateContractBundle().URI,
		ContractBundleSHA256: r.CandidateContractBundle().SHA256,
	}); err != nil {
		return err
	}
	return enqueueCheckFinished(ctx, u, r, now)
}

func handleValidationOK(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleValidationResultInput, now time.Time) error {
	if err := concludeValidated(ctx, d, u, r, now); err != nil {
		return err
	}

	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	d.Telemetry.ReleaseValidationCompleted(ctx, in.ReleaseID, true, len(r.ValidationNodeIDs()), 0, r.StageDuration(releasecheck.StatusValidating))
	recordTerminalTelemetry(ctx, d, r, r.CandidateTopologyRef().NodeCount)
	return nil
}

// handleValidationFailed records a validation rejection. failing carries the
// validation nodes whose stored per-node outcome was not "ok"; it may be empty
// when only a non-ok aggregate_status triggered the rejection. The failing set
// is persisted on the Release aggregate and surfaced in the outbox payload
// alongside the raw aggregate_status so operators can distinguish why the release
// was rejected. The per-node audit rows are sourced from the read model, which
// holds every node's result unless the terminal message had none
// (HandleValidationResult), in which case only present, non-ok nodes appear in
// failing.
//
// A failed node that validation built from its production table, rather than
// built from its own candidate code, did not fail on the release's code.
// release.DecideValidationRejection decides the reason, the detail and the
// failing nodes from that: upstream_build_from_prod_failed, which remediation does not
// try to fix, when only such nodes failed, and validation_failed without them
// when a built node failed too.
func handleValidationFailed(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleValidationResultInput, failing []string, now time.Time) error {
	topo, err := candidateTopology(ctx, d, r)
	if err != nil {
		return err
	}
	prod, err := liveReleaseTopology(ctx, d, u)
	if err != nil {
		return err
	}
	// Which validation nodes were built from their own candidate code; every
	// other validation node was built empty from its production table.
	plan, _, err := validationPlanFor(ctx, d, u, r, topo, prod)
	if err != nil {
		return err
	}
	rebuilt := plan.Rebuilt

	// Build a per-node lookup over the candidate topology so each entry in the
	// rejected payload carries, alongside its outcome:
	//   - candidate_artifact_uri: the S3 pointer (derived per check) to the artifact that was
	//     checked — mirroring the dbt_log_uri pattern as a pointer, not inline
	//     content;
	//   - node_type, file_path, project: the node's kind and source location as
	//     THIS candidate declares them;
	//   - validation_op: how the validation leg prepared the node, the same op
	//     the validation request named for it.
	// The location comes from the candidate topology rather than being resolved
	// downstream because a rejected release is never promoted: the promoted
	// topology holds nothing for a newly-added node, and the previous release's
	// path for a node whose candidate moved it. node_type additionally lets the
	// remediation agent recognise a python node — whose candidate artifact is a
	// JSON validation spec rather than SQL — without a topology lookup of its own.
	type candidateFacts struct {
		artifactURI, nodeType, filePath, project string
		validationOp                             pkg_model.ValidationOp
	}
	factsByNodeID := make(map[string]candidateFacts, len(topo))
	for _, n := range topo {
		op, _ := release.ValidationOpFor(n, rebuilt)
		factsByNodeID[n.UniqueID] = candidateFacts{
			artifactURI:  candidateArtifactURI(d.Bucket, releaseTenant, r.ID(), n),
			nodeType:     n.NodeType,
			filePath:     n.OriginalFilePath,
			project:      n.ProjectName,
			validationOp: op,
		}
	}

	// Which candidate nodes changed against production, so each failing node
	// can name the changed ancestors that may be the root cause of its failure.
	changedSet := make(map[string]bool)
	for _, id := range release.DerivedChangedNodeIDs(topo, prod) {
		changedSet[id] = true
	}

	// Source the per-node audit rows from the projected read model, enriched with
	// each node's candidate artifact pointer, kind, source location and
	// validation op from the candidate topology. A failing node additionally
	// names its changed ancestors, which may be the root cause of its failure.
	var perNode []ports.RejectedNode
	var outcomes []release.NodeOutcome     // every node's status, to split code failures from build-from-production failures
	var notPassed []release.FailedNode     // every node that did not pass, for the summary
	var upstream []release.ChangedAncestor // the changed ancestors of the nodes that failed, for the summary
	for _, nr := range r.PerNodeResults() {
		if nr.Stage != "validation" {
			continue
		}
		f := factsByNodeID[nr.NodeID]
		outcomes = append(outcomes, release.NodeOutcome{NodeID: nr.NodeID, Status: nr.Status})
		entry := ports.RejectedNode{
			NodeID:               nr.NodeID,
			Status:               nr.Status,
			DBTLogURI:            nr.DBTLogURI,
			RunResultsURI:        nr.RunResultsURI,
			CandidateArtifactURI: f.artifactURI,
			NodeType:             f.nodeType,
			FilePath:             f.filePath,
			Project:              f.project,
			ValidationOp:         f.validationOp,
		}
		if nr.Status != release.NodeStatusOK {
			skipped := nr.Status == release.NodeStatusSkipped
			notPassed = append(notPassed, release.FailedNode{NodeID: nr.NodeID, Project: f.project, Skipped: skipped})
			ancestors := release.ChangedAncestors(topo, nr.NodeID, changedSet)
			if !skipped {
				// A skipped node never ran: what sits upstream of it only matters
				// through the node that failed, whose own ancestors are gathered here.
				upstream = append(upstream, ancestors...)
			}
			for _, a := range ancestors {
				entry.ChangedAncestors = append(entry.ChangedAncestors, ports.ChangedAncestor{
					NodeID: a.NodeID, FilePath: a.FilePath, Project: a.Project, Depth: a.Depth,
				})
			}
		}
		perNode = append(perNode, entry)
	}

	// Why a node failed stays with the node, in its result's detail and its log.
	// The release's own operator-facing detail says where to look, from what the
	// topology can say: which nodes failed,
	// how many were skipped because of them, and which changed nodes sit upstream
	// of the failures. Only a leg that a setting or its candidate schema stopped
	// has a text of its own (error_detail), which the switch below adds or takes
	// instead. The summary reuses the ancestors gathered above, so explaining the
	// rejection walks the graph once. A failed node built from production
	// failed on its production table, not on the release's code, and the
	// domain decides the reason, detail and failing nodes from that.
	summary := release.SummarizeValidationFailure(len(r.ValidationNodeIDs()), notPassed, upstream)
	rejection := release.DecideValidationRejection(outcomes, rebuilt, plan.Missing, failing, summary)
	setting, bySetting := settingReason(in.RecipeRefused, in.JobOutOfMemory)
	switch {
	case bySetting && in.CandidateSchemaNotCreated:
		// No node ran: a setting stopped the schema Job, so the worker's
		// sentence is the whole detail.
		rejection = release.ValidationRejection{Reason: setting,
			Detail: in.ErrorDetail, FailingNodes: rejection.FailingNodes}
	case in.CandidateSchemaNotCreated:
		// No node ran: the warehouse refused the candidate schema, which no
		// change to the release's code fixes.
		rejection = release.ValidationRejection{Reason: pkg_model.RejectReasonCandidateSchemaNotCreated,
			Detail: in.ErrorDetail, FailingNodes: rejection.FailingNodes}
	case bySetting:
		// A setting stopped a node's Job, which no change to the release's code
		// fixes and no log explains: the worker's sentence, when it sent one,
		// ends the detail.
		detail := rejection.Detail
		if in.ErrorDetail != "" {
			detail += "; " + in.ErrorDetail
		}
		rejection = release.ValidationRejection{Reason: setting,
			Detail: detail, FailingNodes: rejection.FailingNodes}
	}
	if err := r.Fail(string(rejection.Reason), rejection.Detail, rejection.FailingNodes, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}

	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:           ports.RejectionShapeValidation,
		ReleaseID:       in.ReleaseID,
		Reason:          rejection.Reason,
		FailingNodes:    rejection.FailingNodes,
		AggregateStatus: in.AggregateStatus,
		PerNode:         perNode,
		Repo:            r.Repo(),
		CommitSHA:       r.CommitSHA(),
		CodeBundleURI:   r.CodeBundleURI(),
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

	okCount := len(r.ValidationNodeIDs()) - len(failing)
	d.Telemetry.ReleaseValidationCompleted(ctx, in.ReleaseID, false, okCount, len(failing), r.StageDuration(releasecheck.StatusValidating))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}
