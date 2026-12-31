package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/domain/release"
	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/google/uuid"
)

// ParsedFailedNode is one node topology-controller could not resolve, with
// the source location the candidate declares for it. It carries the location
// because the topology is never published for a failed parse.
type ParsedFailedNode struct {
	NodeID   string
	Kind     pkg_model.ParseFailureKind
	Project  string
	FilePath string
	NodeType string
	Detail   string
}

// HandleParsedManifestInput carries the result of the topology-controller
// parsing a candidate release. Status must be "ok" or "failed". On "ok",
// TopologyRef names the candidate topology artifact topology-controller wrote.
// On "failed", FailureKind says why (a contract value), Detail is the
// operator-facing summary, and FailedNodes lists every node the parse rejected
// (empty for an artifact or internal failure). The Redis binding decodes the
// wire payload and builds this domain-typed input, so it carries no
// serialization tags.
type HandleParsedManifestInput struct {
	ReleaseID     string
	Status        string // "ok" or "failed"
	TopologyRef   release.TopologyRef
	CodeBundleURI string
	// ContractBundle is the contract bundle an ok parse wrote. ContinuoContracts
	// is the version of the continuo-contracts library that read the release's
	// contracts, and ParseTimings how long the parse took, both named by both
	// outcomes.
	ContractBundle    release.ContractBundleRef
	ContinuoContracts string
	ParseTimings      release.ParseTimings
	FailureKind       pkg_model.ParseFailureKind
	Detail            string
	FailedNodes       []ParsedFailedNode
}

// HandleParsedManifest handles the manifest parse result from topology-controller.
//
// On failure: records one `parse` stage result per failed node, transitions the
// release to Rejected under the reason ParseReason maps from the failure kind,
// and emits release.rejected:v1 with stage `parse`.
// On success: reads the candidate topology artifact, computes the validation closure,
// transitions to Validating, and emits validation.requested:v1.
// A check of the kind ontology met while the install's ontology switch is off is
// rejected invalid_artifact whatever the result, with ErrOntologyDisabled as
// its detail (rejectOntologyCheckWhileSwitchOff), so neither a bootstrap nor a
// nothing-to-validate promotion reaches it: topology-controller ignores the
// ontology file then, so its ok result vouches for nothing.
func HandleParsedManifest(ctx context.Context, d *Deps, in HandleParsedManifestInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	// Get, not Load (no FOR UPDATE): the parse leg has a single writer of this
	// row. Only one check is active at a time — AdvanceQueue promotes the next
	// queued check to a leg only when none is active — and release.parsed
	// is that check's single terminal parse message, the same single-transition
	// shape as the compile- and seed-build-result legs, which also Get. The only
	// concurrent writers of a check row are the per-node validation upserts a later
	// leg fans out; those handlers (HandleNodeValidationResult,
	// HandleValidationResult) Load to serialize on the row. The parse leg has no
	// such contention, so FOR UPDATE would only add lock cost without changing
	// the outcome.
	//
	// Using Get also means this transaction holds no check-row FOR UPDATE when a
	// promote path (promoteBootstrap, or the nothing-to-validate short-circuit)
	// later takes the release-queue advisory lock inside promoteToProduction:
	// with only one of the two locks ever held here, there is no advisory↔check-row
	// ordering to invert, so no lock taken here needs reordering.
	r, err := u.ReleaseCheckRepo().Get(ctx, in.ReleaseID)
	if err != nil {
		return fmt.Errorf("get release: %w", err)
	}
	if r == nil {
		// The release referenced by this parse result no longer exists (pruned,
		// or a stale/duplicate message reclaimed for a deleted release). Ack and
		// drop rather than dereference a nil aggregate.
		d.Logger.Warn("parsed manifest for unknown release; dropping",
			"release_id", in.ReleaseID)
		return nil
	}

	now := d.Clock.Now()
	if isOntologyCheckWhileSwitchOff(d, r) {
		return rejectOntologyCheckWhileSwitchOff(ctx, d, u, r, now)
	}

	// Both outcomes name the continuo-contracts version that read the release's
	// contracts and how long the parse took; the check keeps them whether the parse
	// ended ok or failed.
	r.SetContinuoContracts(in.ContinuoContracts)
	r.SetParseTimings(in.ParseTimings)

	if in.Status == "failed" {
		return handleParseFailed(ctx, d, u, r, in, now)
	}
	return handleParseOK(ctx, d, u, r, in, now)
}

// parseReasons maps each parse failure kind to the reject reason stored on the
// check and emitted on release.rejected:v1. Every contract kind has an entry
// (pinned by TestHandleParsedManifest_Failed_ReasonPerKind), and every value is
// a declared reject_reason (pinned by TestParseReasonsAreDeclaredRejectReasons).
var parseReasons = map[pkg_model.ParseFailureKind]pkg_model.RejectReason{
	pkg_model.ParseFailureKindInvalidSQL:           pkg_model.RejectReasonInvalidSQL,
	pkg_model.ParseFailureKindUnqualifiedReference: pkg_model.RejectReasonUnqualifiedReference,
	pkg_model.ParseFailureKindInvalidContract:      pkg_model.RejectReasonInvalidContract,
	pkg_model.ParseFailureKindInvalidArtifact:      pkg_model.RejectReasonInvalidArtifact,
	pkg_model.ParseFailureKindInternal:             pkg_model.RejectReasonInternalError,
}

// ParseReason resolves a parse failure kind to its reject reason. A kind this
// build does not know is reported as internal_error: the release still
// rejects and the queue still advances, and the detail names the value.
func ParseReason(kind pkg_model.ParseFailureKind) pkg_model.RejectReason {
	if r, ok := parseReasons[kind]; ok {
		return r
	}
	return pkg_model.RejectReasonInternalError
}

func handleParseFailed(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleParsedManifestInput, now time.Time) error {
	reason := ParseReason(in.FailureKind)
	detail := in.Detail
	if !in.FailureKind.IsValid() {
		detail = fmt.Sprintf("unknown failure_kind %q: %s", in.FailureKind, in.Detail)
	}

	results := make([]releasecheck.NodeValidationResult, 0, len(in.FailedNodes))
	failing := make([]string, 0, len(in.FailedNodes))
	perNode := make([]ports.RejectedNode, 0, len(in.FailedNodes))
	for _, n := range in.FailedNodes {
		results = append(results, releasecheck.NodeValidationResult{
			NodeID: n.NodeID, Status: "failed", FilePath: n.FilePath, NodeType: n.NodeType,
			Detail: n.Detail,
		})
		failing = append(failing, n.NodeID)
		perNode = append(perNode, ports.RejectedNode{
			NodeID: n.NodeID, Status: "failed", Kind: string(n.Kind), Detail: n.Detail,
			FilePath: n.FilePath, Project: n.Project, NodeType: n.NodeType,
		})
	}
	if len(results) > 0 {
		r.RecordStageResults("parse", results)
	}
	if in.FailureKind.Healable() && len(in.FailedNodes) == 0 {
		// A healable kind is one the remediation classifier can act on, but it
		// can only act per node: with no failed nodes the release rejects and
		// nothing downstream has a fix target.
		d.Logger.Warn("parse failed with a healable kind but no failed nodes; release rejected without a remediation trigger",
			"release_id", in.ReleaseID, "failure_kind", string(in.FailureKind))
	}
	if err := r.Fail(string(reason), detail, failing, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}

	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:         ports.RejectionShapeParse,
		ReleaseID:     in.ReleaseID,
		Reason:        reason,
		ErrorDetail:   detail,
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
	d.Telemetry.ReleaseParseCompleted(ctx, in.ReleaseID, false, r.StageDuration(releasecheck.StatusParsing))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}

// rejectUnreadableTopology rejects a release whose parse result names a
// topology artifact that cannot be read: absent, not matching its checksum, or
// not named at all. Reading it again cannot change that, so the release ends
// through the parse failure path with internal_error — continuo's own failure,
// which no change to the user's source fixes — and the queue moves on.
func rejectUnreadableTopology(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleParsedManifestInput, cause error, now time.Time) error {
	d.Logger.Error("candidate topology artifact is unreadable; rejecting the release",
		"release_id", in.ReleaseID, "topology_uri", in.TopologyRef.URI, "error", cause)
	failed := in
	failed.Status = "failed"
	failed.FailureKind = pkg_model.ParseFailureKindInternal
	failed.Detail = fmt.Sprintf("the candidate topology artifact %q could not be read: %v", in.TopologyRef.URI, cause)
	failed.FailedNodes = nil
	return handleParseFailed(ctx, d, u, r, failed, now)
}

func handleParseOK(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, in HandleParsedManifestInput, now time.Time) error {
	// The parse result names the candidate topology artifact; it is read once
	// here. An artifact that is missing or does not match its checksum can
	// never be read, so the release is rejected rather than left parsing. Any
	// other load error means the object store is unreachable: it is returned so
	// the consumer pauses and redelivers this result once the store answers.
	if in.TopologyRef.IsZero() {
		return rejectUnreadableTopology(ctx, d, u, r, in, errors.New("the parse result names no topology artifact"), now)
	}
	topo, err := d.Topologies.Load(ctx, in.TopologyRef)
	if errors.Is(err, ports.ErrTopologyArtifactNotFound) || errors.Is(err, ports.ErrTopologyArtifactCorrupt) {
		return rejectUnreadableTopology(ctx, d, u, r, in, err, now)
	}
	if err != nil {
		return fmt.Errorf("load candidate topology %s: %w", in.TopologyRef.URI, err)
	}
	r.SetCodeBundleURI(in.CodeBundleURI)
	r.SetCandidateContractBundle(in.ContractBundle)

	// A relation must be produced by exactly one node, and a unique_id must
	// identify exactly one node — two independent checks. Two nodes claiming
	// the same relation write the same warehouse table, the second silently
	// replacing the first in the promoted topology, the live release and the
	// code bundle. Two nodes sharing a unique_id are indistinguishable to
	// every downstream lookup keyed on it — the code bundle, the candidate
	// object key, release-controller's own topology walks,
	// catalog's node MERGE — so one is silently erased regardless of
	// whether their resolved relations also collide. Checked here, above the
	// bootstrap branch, because the candidate topology recorded at this
	// point feeds every later route to promoteToProduction: the bootstrap
	// branch below, the nothing-to-validate short-circuit later in this
	// function, and the normal post-validation promotion
	// (handle_validation_result.go); the seed-build leg never promotes, since
	// the validation leg checks every seed it built. One check here covers
	// all three.
	if claims := release.DuplicateClaims(topo); len(claims) > 0 {
		return rejectDuplicateTable(ctx, d, u, r, in.ReleaseID, claims, now)
	}

	// A node that asks for more memory or CPU than its project's maximum Job
	// size would only be refused by the worker, so the release is rejected
	// here. Every node of the releasing project is checked, not only the
	// changed ones: the asked size is no part of a node's content. A node of
	// another project never blocks this release. Above the bootstrap branch,
	// which promotes with no validation.
	over, err := nodesOverMaxJobSize(ctx, u, r, topo)
	if err != nil {
		return err
	}
	if len(over) > 0 {
		return rejectOverMaxJobSize(ctx, d, u, r, over, now)
	}

	// A bootstrap release skips validation entirely: it becomes the live release
	// and swaps topology directly. This is the one-time cutover (or a trusted
	// re-baseline) where the live release is absent or does not match and normal
	// validation would reject every cross-project upstream as new.
	if r.IsBootstrap() {
		return promoteBootstrap(ctx, d, u, r, in.ReleaseID, in.TopologyRef, topo, now)
	}

	prod, err := liveReleaseTopology(ctx, d, u)
	if err != nil {
		return err
	}
	notices, dependentsChecks := releaseNotices(d, r, topo, prod)
	r.SetNotices(notices)

	// Derive the validation build sets: candidate nodes rebuilt from their own
	// SQL rather than built from production, split into the fix's own delta
	// (scope) and the rejected release's validated-ok changes (context). A
	// production release returns every node that differs from the live release
	// as scope with no context (bootstrap, with no live release, treats every candidate
	// node as new and validates the whole topology). A fix's release check splits
	// the two so the fix's shared changed ancestor is rebuilt for context
	// without expanding this check to a sibling project's still-unfixed failure.
	scope, contextRebuilds, err := changedNodeIDsFor(ctx, u, d, r, topo, prod)
	if err != nil {
		return err
	}

	// Plan the candidate build as if production held every table
	// (release.PlanValidation): the scope and every node below it rebuilt from
	// its code, the fix's context rebuilds those nodes read rebuilt too, and
	// each table a rebuilt node reads built empty from its production shape.
	// Nothing above such a table is built. When the plan builds a table from
	// its production shape, the table check asks production first which
	// tables it holds, and the plan is fixed once it answers
	// (HandleTableCheckResult). The execution-controller runs each rebuilt
	// node after its upstreams in the check, and the validation pod reads each
	// upstream table its candidate_tables lists from the candidate schema.
	plan := release.PlanValidation(topo, scope, contextRebuilds, nil)
	validationIDs := plan.NodeIDs

	// Every node built from its code must have all its upstreams present in the
	// candidate topology; an upstream absent from it cannot be built into the
	// candidate schema and would fail the node's build with a missing relation.
	// Reject early with a clear, actionable message instead. A node built from
	// its production shape reads only its production table, so its upstreams
	// do not matter.
	if edges := release.UnbuildableCrossProjectUpstreams(topo, plan.RebuiltNodeIDs()); len(edges) > 0 {
		return rejectUnbuildableCrossProjectUpstream(ctx, d, u, r, in.ReleaseID, edges, now)
	}

	changedByFix := nodesTheFixChanged(r, scope)

	// Nothing to validate: no candidate node is new or content-changed vs prod
	// (e.g. a release that only bumps image tags, or removes a node). Emitting an
	// empty validation.requested would be rejected by execution-controller as a
	// permanent parse error, so no validation.completed would ever arrive and the
	// release would block the queue indefinitely. Promote directly instead — an
	// empty candidate diff trivially passes the gate.
	//
	// A fix's release check takes the same trivial pass, ending in passed instead
	// of promoted (promoteToProduction): a candidate identical to production IS
	// production's already-proven code, so the fix it carries is proven by
	// identity with that baseline. This is the shape of a fix that restores a
	// compile-broken model to its promoted content — its release check already
	// proved the fix by compiling it, and there is nothing left to measure.
	// Only a fix's release check whose candidate declares no node at all is rejected
	// here: it measured nothing and can prove nothing.
	if len(validationIDs) == 0 {
		if r.Kind() == releasecheck.KindFix && len(topo) == 0 {
			return failFixNothingToValidate(ctx, d, u, r, now)
		}
		if err := r.TransitionToValidating(in.TopologyRef, validationIDs, now); err != nil {
			return fmt.Errorf("transition to validating: %w", err)
		}
		if err := concludeValidated(ctx, d, u, r, now); err != nil {
			return err
		}
		if err := u.Commit(); err != nil {
			return fmt.Errorf("commit: %w", err)
		}
		// Record the parse, a zero-node validation and the promotion, as a
		// normal pass does. The validation call is made, and the telemetry
		// adapter observes no validating sample for a release that validates
		// no node.
		d.Telemetry.ReleaseParseCompleted(ctx, in.ReleaseID, true, r.StageDuration(releasecheck.StatusParsing))
		d.Telemetry.ReleaseValidationCompleted(ctx, in.ReleaseID, true, 0, 0, r.StageDuration(releasecheck.StatusValidating))
		recordTerminalTelemetry(ctx, d, r, len(topo))
		return nil
	}

	// A plan that builds a table from its production shape asks production
	// first which of the tables it may copy production holds; the plan is
	// fixed once the table check answers (HandleTableCheckResult).
	if tables := release.TablesToCheck(topo, plan); len(tables) > 0 {
		return requestTableCheck(ctx, d, u, r, in.TopologyRef, tables, now)
	}
	return requestCandidateBuild(ctx, d, u, r, in.TopologyRef, topo, plan, changedByFix, dependentsChecks, releasecheck.StatusParsing, now)
}

// requestCandidateBuild starts the candidate build of a check whose plan is
// fixed, ending the leg ended (parsing, or checking_tables after a table
// check), whose duration it reports.
//
// New or changed seeds of the plan, and seeds production lacks, are built
// into the candidate schema (the team's image, with no rows) before
// validation, so the models that read them validate against their structure:
// the check goes to the seed-build leg, and validation.requested, which checks
// each built seed (check_seed), is emitted later, on seed.build.completed. Any
// other plan goes straight to validation.
func requestCandidateBuild(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check,
	ref release.TopologyRef, topo release.Topology, plan release.ValidationPlan, changedByFix map[string]bool,
	dependentsChecks map[string]*seedreload.DependentsCheck, ended releasecheck.Status, now time.Time) error {
	releaseID := r.ID()
	validationIDs := plan.NodeIDs
	seedIDs := newChangedSeedIDs(topo, validationIDs, plan.Rebuilt)
	if len(seedIDs) > 0 {
		return emitSeedBuildRequested(ctx, d, u, r, ref, topo, validationIDs, seedIDs, dependentsChecks, changedByFix, ended, now)
	}

	if err := r.TransitionToValidating(ref, validationIDs, now); err != nil {
		return fmt.Errorf("transition to validating: %w", err)
	}

	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}

	if err := requestValidation(ctx, d, u, r, topo, validationIDs, plan, changedByFix); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	recordLegEnded(ctx, d, r, ended)
	d.Telemetry.ReleaseValidationRequested(ctx, releaseID, len(validationIDs))
	return nil
}

// requestValidation writes the validation.requested:v1 entry of r, whose plan
// builds the nodes validationIDs, to u's outbox; the caller commits u.
//
// project is the releasing project, whose roles the schema Jobs run with; each
// node's Job runs with the roles of the project the node belongs to
// (project_name). fix marks a fix's release check, and changed_by_fix each
// node the fix changed, whose Job runs the fix's code with the releasing
// project's verify login. source_overlay_uri names the fix's proposed source
// files: the Job of each model or snapshot the fix changed lays them over the
// project before the team's dbt builds it. A candidate release has none.
func requestValidation(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, topo release.Topology,
	validationIDs []string, plan release.ValidationPlan, changedByFix map[string]bool) error {
	releaseID := r.ID()
	inSet := make(map[string]bool, len(validationIDs))
	for _, id := range validationIDs {
		inSet[id] = true
	}
	body := map[string]any{
		"release_id":        releaseID,
		"project":           r.ChangedProject(),
		"fix":               r.Fix() != nil,
		"mode":              "validation",
		"nodes":             validationNodesInOrder(d.Bucket, releaseID, topo, validationIDs, inSet, plan, changedByFix),
		"node_ids_in_order": validationIDs,
		"image_tags":        r.ImageTags(),
		"image_digests":     r.ImageDigests(),
		"candidate_schema":  CandidateSchemaFor(releaseID),
		"dbt_flags":         []string{"--empty"},
	}
	if uri := r.SourceOverlayURI(); uri != "" {
		body["source_overlay_uri"] = uri
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	if err := u.OutboxRepo().Create(ctx, &pkgoutbox.Entry{
		ID:            uuid.New(),
		AggregateType: "release-controller",
		AggregateID:   AggregateIDForRelease(releaseID),
		EventType:     "validation_requested",
		Payload:       payload,
		StreamName:    streams.ValidationRequestedV1,
		Status:        "pending",
	}); err != nil {
		return fmt.Errorf("outbox insert: %w", err)
	}
	return nil
}

// recordLegEnded reports the duration of the leg that ended with a fixed
// plan: the parse, or the table check.
func recordLegEnded(ctx context.Context, d *Deps, r *releasecheck.Check, ended releasecheck.Status) {
	if ended == releasecheck.StatusCheckingTables {
		d.Telemetry.ReleaseTableCheckCompleted(ctx, r.ID(), true, r.StageDuration(releasecheck.StatusCheckingTables))
		return
	}
	d.Telemetry.ReleaseParseCompleted(ctx, r.ID(), true, r.StageDuration(releasecheck.StatusParsing))
}

// changedNodeIDsFor returns the check's validation build sets — the candidate
// node ids rebuilt from their own SQL rather than built empty from
// production, split into two roles:
//   - scope: the fix's own delta. These seed the downstream validation
//     closure, so the check measures the fix and everything below it.
//   - context: nodes the rejected release changed and validated ok, rebuilt so
//     the scope closure sees the shape that release produced, but which never
//     seed the closure themselves.
//
// A candidate release, and every fix's release check that names no verified
// release, returns every node that differs from the live release as scope with
// no context (bootstrap, with no live release, treats every candidate node as
// new and validates the whole topology).
//
// A fix's release check exists to verify a proposed fix, and it is measured
// against the graph the rejection happened in: the rejected candidate plus the
// fix (release.FixBuildSets). Splitting scope from context is what
// keeps a fix spanning two projects shippable: each project's fix is a separate
// check, so it rebuilds a shared changed ancestor for context but must not let
// that ancestor drag the OTHER project's still-broken descendant — named in the
// rejected release's failing_nodes — into this check and re-fail it. A node the
// rejected release recorded as not ok that the fix did not touch is in neither
// set; a node another release promoted since the rejection matches the live
// release and is in neither set.
//
// If the verified release cannot be read, never parsed far enough to hold a
// candidate topology, or its artifact is missing or corrupt, the fix's release
// check falls back to the plain diff against the live release as scope — a weaker but
// still-running check, mirroring assembleFor's graceful degradation. An
// unreachable object store is returned as an error instead: measuring a fix
// against the wrong baseline because of an outage would be silent and wrong.
func changedNodeIDsFor(ctx context.Context, u uow.UnitOfWork, d *Deps, r *releasecheck.Check, topo, prod release.Topology) (scope, contextRebuilds []string, err error) {
	changedVsProd := release.DerivedChangedNodeIDs(topo, prod)
	if r.Kind() == releasecheck.KindCandidate || r.VerifiesReleaseID() == "" {
		return changedVsProd, nil, nil
	}
	original, err := u.ReleaseCheckRepo().Get(ctx, r.VerifiesReleaseID())
	if err != nil || original == nil {
		d.Logger.Warn("a fix's release check verifies a release that cannot be read; measuring its changed set against production instead",
			"release_id", r.ID(), "verifies_release_id", r.VerifiesReleaseID(), "error", err)
		return changedVsProd, nil, nil
	}
	originalTopo, err := candidateTopology(ctx, d, original)
	if errors.Is(err, ports.ErrTopologyArtifactNotFound) || errors.Is(err, ports.ErrTopologyArtifactCorrupt) {
		d.Logger.Warn("the verified release's topology artifact cannot be read; measuring the fix's changed set against production instead",
			"release_id", r.ID(), "verifies_release_id", original.ID(), "error", err)
		return changedVsProd, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if len(originalTopo) == 0 {
		d.Logger.Warn("the verified release has no candidate topology; measuring the fix's changed set against production instead",
			"release_id", r.ID(), "verifies_release_id", original.ID())
		return changedVsProd, nil, nil
	}
	scope, contextRebuilds = release.FixBuildSets(topo, prod, originalTopo, original.FailingNodes())
	return scope, contextRebuilds, nil
}

// validationPlanFor plans a check's candidate build again, for a leg after the
// parse leg (release.PlanValidation over the check's scope and context
// rebuilds), and the nodes the fix changed (nodesTheFixChanged). The
// seed-build leg reads them to find the seeds it just built, what each node
// waits for and which nodes the fix changed, and the validation-result leg
// reads the plan to tell a node checked from its own code from an upstream
// built from its production shape. Both derive them exactly as the parse leg
// did when it requested the check, so every leg names the same validation op
// and login for a node.
func validationPlanFor(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, topo, prod release.Topology) (release.ValidationPlan, map[string]bool, error) {
	scope, contextRebuilds, err := changedNodeIDsFor(ctx, u, d, r, topo, prod)
	if err != nil {
		return release.ValidationPlan{}, nil, err
	}
	return release.PlanValidation(topo, scope, contextRebuilds, r.MissingProductionTables()), nodesTheFixChanged(r, scope), nil
}

// nodesTheFixChanged is the set of nodes a fix's release check builds from
// the code the fix changed, its scope (changedNodeIDsFor), whose Jobs run
// the fix's code with the releasing project's verify login; nil for a
// candidate release, whose nodes run no fix's code.
func nodesTheFixChanged(r *releasecheck.Check, scope []string) map[string]bool {
	if r.Kind() != releasecheck.KindFix {
		return nil
	}
	out := make(map[string]bool, len(scope))
	for _, id := range scope {
		out[id] = true
	}
	return out
}

// newChangedSeedIDs returns the validation-set node IDs that are dbt-seeds the
// check rebuilds (new or content-changed, a fix's context rebuild, or one
// production has no table for). Each has no compiled SQL and cannot be built
// from production, so the seed-build leg creates its candidate table, with no
// rows, and the validation leg checks it (check_seed). Sorted for determinism.
func newChangedSeedIDs(topo release.Topology, validationIDs []string, rebuiltFromCandidate map[string]bool) []string {
	inSet := make(map[string]bool, len(validationIDs))
	for _, id := range validationIDs {
		inSet[id] = true
	}
	var out []string
	for _, n := range topo {
		if inSet[n.UniqueID] && rebuiltFromCandidate[n.UniqueID] && n.NodeType == "dbt-seed" {
			out = append(out, n.UniqueID)
		}
	}
	sort.Strings(out)
	return out
}

// seedBuildNodesInOrder returns one map per seed node (sorted by seedIDs order)
// carrying the fields execution-controller needs to build the seed into the
// candidate schema with the team image. No candidate_artifact_uri / validation_op:
// seeds are built, not checked by the adapter; no upstreams: seeds are roots.
// A seed that asks for memory or CPU carries it as memory_bytes and
// cpu_millicores.
// A seed with an entry in dependentsChecks also carries it as dependents_check,
// the check execution-controller runs against the warehouse before the seed loads.
// A seed of changedByFix (the seeds a fix's release check builds from the code
// the fix changed) carries changed_by_fix: only its Job lays the fix's overlay
// and runs with the releasing project's verify login.
func seedBuildNodesInOrder(topo release.Topology, seedIDs []string, dependentsChecks map[string]*seedreload.DependentsCheck,
	changedByFix map[string]bool) []map[string]any {
	byID := make(map[string]release.Node, len(topo))
	for _, n := range topo {
		byID[n.UniqueID] = n
	}
	out := make([]map[string]any, 0, len(seedIDs))
	for _, id := range seedIDs {
		n, ok := byID[id]
		if !ok {
			continue
		}
		seed := map[string]any{
			"unique_id":    n.UniqueID,
			"project_name": n.ProjectName,
			"node_type":    n.NodeType,
			"schema_name":  n.SchemaName,
			"table_name":   n.TableName,
			"image_tag":    n.ImageTag,
		}
		if n.ImageDigest != "" {
			seed["image_digest"] = n.ImageDigest
		}
		putAskedSize(seed, n.Asked)
		if p := dependentsChecks[id]; p != nil {
			seed["dependents_check"] = events.DependentsCheckOf(p)
		}
		if changedByFix[id] {
			seed["changed_by_fix"] = true
		}
		out = append(out, seed)
	}
	return out
}

// emitSeedBuildRequested transitions the release to SeedBuilding (recording the
// reference to the candidate topology + validation IDs for the later validation.requested),
// emits seed.build.requested:v1 with ONLY the seed nodes, and commits.
// dependentsChecks holds the report-mode dependents check of each noticed seed.
func emitSeedBuildRequested(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check,
	ref release.TopologyRef, topo release.Topology, validationIDs, seedIDs []string,
	dependentsChecks map[string]*seedreload.DependentsCheck, changedByFix map[string]bool, ended releasecheck.Status, now time.Time) error {
	releaseID := r.ID()

	if err := r.TransitionToSeedBuilding(ref, validationIDs, now); err != nil {
		return fmt.Errorf("transition to seed building: %w", err)
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}

	candidateSchema := CandidateSchemaFor(releaseID)
	body := map[string]any{
		"release_id":        releaseID,
		"project":           r.ChangedProject(),
		"fix":               r.Fix() != nil,
		"mode":              "seed_build",
		"candidate_schema":  candidateSchema,
		"image_tags":        r.ImageTags(),
		"image_digests":     r.ImageDigests(),
		"seeds":             seedBuildNodesInOrder(topo, seedIDs, dependentsChecks, changedByFix),
		"seed_ids_in_order": seedIDs,
	}
	// A fix's release check carries the overlay of proposed source files; the
	// Job of each seed the fix changed (changed_by_fix) lays it over the
	// checked-in project so a fixed seed CSV is what gets loaded. Omitted
	// entirely for a candidate release.
	if uri := r.SourceOverlayURI(); uri != "" {
		body["source_overlay_uri"] = uri
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	if err := u.OutboxRepo().Create(ctx, &pkgoutbox.Entry{
		ID:            uuid.New(),
		AggregateType: "release-controller",
		AggregateID:   AggregateIDForRelease(releaseID),
		EventType:     "seed_build_requested",
		Payload:       payload,
		StreamName:    streams.SeedBuildRequestedV1,
		Status:        "pending",
	}); err != nil {
		return fmt.Errorf("outbox insert: %w", err)
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	recordLegEnded(ctx, d, r, ended)
	d.Telemetry.ReleaseSeedBuildRequested(ctx, releaseID, len(seedIDs))
	return nil
}

// promoteBootstrap promotes a bootstrap release without validation: it records
// the reference to the candidate topology (TransitionToValidating with no validation nodes) and
// runs the shared promoteToProduction path, which makes it the live release and emits
// release.promoted:v1. It calls Telemetry for the parse, a zero-node validation
// and the promotion, as any other promotion does (the adapter observes no
// validating sample for a zero-node validation).
func promoteBootstrap(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, releaseID string, ref release.TopologyRef, topo release.Topology, now time.Time) error {
	// A bootstrap reloads every changed seed on promotion, so it gets notices
	// against the production it replaces. A rebaseline reloads none, so it
	// needs no production topology for them.
	var prod release.Topology
	if !r.IsRebaseline() {
		var err error
		if prod, err = liveReleaseTopology(ctx, d, u); err != nil {
			return err
		}
	}
	notices, _ := releaseNotices(d, r, topo, prod)
	r.SetNotices(notices)

	// TransitionToValidating records the reference to the candidate topology
	// artifact and satisfies promoteToProduction's Validating precondition; no
	// nodes are submitted to validation.
	if err := r.TransitionToValidating(ref, nil, now); err != nil {
		return fmt.Errorf("transition to validating (bootstrap): %w", err)
	}
	// A fix's release check is never bootstrap (NewFix never sets it), so
	// this always calls promoteToProduction directly rather than
	// concludeValidated: the check reaching here is always a candidate.
	if err := promoteToProduction(ctx, d, u, r, now); err != nil {
		return err
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	// okCount and failCount are 0: a bootstrap validates no nodes, as on the
	// no-validation promote path, and the telemetry adapter observes no
	// validating sample for it.
	d.Telemetry.ReleaseParseCompleted(ctx, releaseID, true, r.StageDuration(releasecheck.StatusParsing))
	d.Telemetry.ReleaseValidationCompleted(ctx, releaseID, true, 0, 0, r.StageDuration(releasecheck.StatusValidating))
	recordTerminalTelemetry(ctx, d, r, len(topo))
	return nil
}

// releaseNotices returns the seed reload notices of r against the production
// topology prod, and the report-mode dependents check of each noticed seed whose load
// goes ahead. A fix's release check gets an empty list and an empty map, since it
// never promotes. So does a rebaseline release: its promotion records every
// seed as loaded at its new fingerprint and reloads none.
func releaseNotices(d *Deps, r *releasecheck.Check, candidate, prod release.Topology) ([]release.Notice, map[string]*seedreload.DependentsCheck) {
	if r.Kind() == releasecheck.KindFix {
		d.Logger.Info("fix's release check: no seed reload notices", "release_id", r.ID())
		return []release.Notice{}, map[string]*seedreload.DependentsCheck{}
	}
	if r.IsRebaseline() {
		d.Logger.Info("rebaseline release: no seed reload notices", "release_id", r.ID())
		return []release.Notice{}, map[string]*seedreload.DependentsCheck{}
	}
	notices, dependentsChecks := release.BuildNotices(candidate, prod, d.Family, d.Engine, r.IsBootstrap())
	for _, n := range notices {
		d.Logger.Info("seed reload notice", "release_id", r.ID(), "node_id", n.NodeID, "prediction", n.Prediction)
	}
	return notices, dependentsChecks
}

// validationNodesInOrder returns one map per validation node in lexical
// (sorted) order, carrying the per-node fields execution-controller needs to
// build a candidate dbt job. upstream_node_ids lists the nodes of inSet (intra-
// AND cross-project) that must succeed before this node can run its candidate
// schema build (release.ValidationPlan.WaitsFor: a rebuilt node's upstreams in
// the leg, none for a node built from its production shape).
// candidate_artifact_uri is derived from the check and the node
// (candidateArtifactURI), and candidate_tables lists the upstream tables the
// node's validation pod reads from the candidate schema
// (release.ValidationPlan.CandidateTables: none for a node built from its
// production shape). project_name is the project the node belongs to, whose
// login builds it, and changed_by_fix, set only on a node in changedByFix,
// marks a node the fix changed, whose Job runs the fix's code with the
// releasing project's verify login. A node the team's own dbt builds, a model or
// snapshot built from its SQL (build_from_sql) whose build makes one table
// (release.Node.DbtBuildsOneTable), also carries what dbt knows it by,
// manifest_unique_id and original_file_path, and the memory and CPU it asks
// for; the validation runtime builds any other one from its SQL alone. Dispatch
// ordering is deterministic but
// NOT topological; per-node execution sequencing is enforced at runtime by
// the execution-controller's gating on upstream_node_ids, not by position in
// this list.
func validationNodesInOrder(bucket, releaseID string, topo release.Topology, validationIDs []string, inSet map[string]bool, plan release.ValidationPlan, changedByFix map[string]bool) []map[string]any {
	byID := topo.ByID()
	out := make([]map[string]any, 0, len(validationIDs))
	for _, id := range validationIDs {
		n, ok := byID[id]
		if !ok {
			continue
		}
		op, prodSchema := release.ValidationOpFor(n, plan.Rebuilt)
		node := map[string]any{
			"unique_id":              n.UniqueID,
			"project_name":           n.ProjectName,
			"node_type":              n.NodeType,
			"schema_name":            n.SchemaName,
			"table_name":             n.TableName,
			"image_tag":              n.ImageTag,
			"upstream_node_ids":      plan.WaitsFor(topo, id, inSet),
			"candidate_artifact_uri": candidateArtifactURI(bucket, releaseTenant, releaseID, n),
			"candidate_tables":       plan.CandidateTables(byID, id),
			"validation_op":          string(op),
			"prod_schema":            prodSchema,
		}
		if n.RelationName != "" {
			node["relation_name"] = n.RelationName
		}
		if n.ImageDigest != "" {
			node["image_digest"] = n.ImageDigest
		}
		if changedByFix[id] {
			node["changed_by_fix"] = true
		}
		if op == pkg_model.ValidationOpBuildFromSQL && n.DbtBuildsOneTable() {
			node["manifest_unique_id"] = n.ManifestUniqueID
			node["original_file_path"] = n.OriginalFilePath
			putAskedSize(node, n.Asked)
		}
		out = append(out, node)
	}
	return out
}

// putAskedSize puts the memory and the CPU a node asks for its Jobs on its
// entry of a leg request, as memory_bytes and cpu_millicores; one it does not
// ask for stays absent.
func putAskedSize(entry map[string]any, asked pkg_model.JobAmounts) {
	if asked.MemoryBytes > 0 {
		entry["memory_bytes"] = asked.MemoryBytes
	}
	if asked.CPUMillicores > 0 {
		entry["cpu_millicores"] = asked.CPUMillicores
	}
}

var nonAlphanumUnderscore = regexp.MustCompile(`[^a-zA-Z0-9_]`)

// SanitizeSchemaSuffix converts a release ID into a dbt schema-name suffix by
// replacing all non-alphanumeric characters (except underscore) with underscores.
// It is used by CandidateSchemaFor to construct the candidate schema name.
func SanitizeSchemaSuffix(s string) string {
	return nonAlphanumUnderscore.ReplaceAllString(s, "_")
}

// failFixNothingToValidate ends a fix's release check whose packaged
// candidate declares no node at all.
//
// A fix's release check runs the real legs for one purpose: to find out
// whether a proposed fix passes them. Its terminal "passed" status is the
// only evidence anyone has that the fix works, and it is what a human is
// shown before being asked to merge that fix. A candidate with no node would
// have built and checked nothing, so taking the trivial-pass path here would
// report an unmeasured fix as verified. It fails instead, which routes it
// into the handling a fix that failed its release check already gets: the try
// is recorded as failed with this reason as its evidence, and either the next
// try starts or the operator is left with the failure.
//
// A non-empty candidate whose every node matches production is NOT this case:
// that candidate is production's own proven code, so the fix is proven by
// identity with it and its release check ends passed (see handleParseOK).
//
// A fix's release check failure is never a release rejection (Global Constraint):
// this emits no release.rejected:v1, only release_check.finished:v1, so
// remediation derives no failure evidence from it and opens no heal trigger
// for it.
func failFixNothingToValidate(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, now time.Time) error {
	const detail = "a fix's release check verifies the fix by running it through every leg, and its candidate " +
		"declares no node at all, so nothing was built or checked and the fix is unproven"

	if err := r.Fail(string(pkg_model.RejectReasonNothingToValidate), detail, nil, now); err != nil {
		return fmt.Errorf("transition to failed: %w", err)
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
	// The parse itself succeeded; the check is failed because what it proposes
	// cannot be measured, not on a malformed artifact.
	d.Telemetry.ReleaseParseCompleted(ctx, r.ID(), true, r.StageDuration(releasecheck.StatusParsing))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}

// rejectUnbuildableCrossProjectUpstream transitions the release to Rejected and
// emits release.rejected:v1 naming the offending edge(s) — upstreams that are
// referenced by a changed node but absent from the candidate topology and
// therefore cannot be built into the candidate schema.
func rejectUnbuildableCrossProjectUpstream(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check, releaseID string, edges []release.CrossProjectEdge, now time.Time) error {
	ended := r.Status()
	detail := formatCrossProjectEdges(edges)
	if err := r.Fail(string(pkg_model.RejectReasonUnbuildableCrossProjectUpstream), detail, nil, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}
	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:       ports.RejectionShapeUnbuildableUpstream,
		ReleaseID:   releaseID,
		Reason:      pkg_model.RejectReasonUnbuildableCrossProjectUpstream,
		ErrorDetail: detail,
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
	// The leg that fixed the plan, the parse or the table check, succeeded; the
	// release is rejected on its plan, not on that leg.
	recordLegEnded(ctx, d, r, ended)
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}

// rejectDuplicateTable transitions the release to Rejected and emits
// release.rejected:v1 naming every node in every collision — both relation
// collisions (two nodes writing the same warehouse table) and identity
// collisions (two nodes sharing a unique_id). Each per_node entry carries the
// claimant a rename should target — the changed project's, when it has one —
// plus the competing claimant's project and file path, so the remediation
// classifier can build evidence without resolving the source location
// itself. That resolution is not available downstream: a rejected release is
// never promoted, so GetNodeLocation (which serves the promoted topology)
// holds nothing for these nodes. relation_id carries the contested relation itself
// (DuplicateClaim.RelationID), separately from node_id (the target
// claimant's own identity): remediation's classification signature and the
// remediation agent's rename prompt need the relation, not the target's
// declared name, or they name the wrong thing whenever the two differ (a
// node with an alias override).
//
// node_type carries the target claimant's kind (dbt-model, dbt-seed,
// dbt-snapshot, python-node, python-csv, or python-api) so remediation can tell, without a topology
// lookup of its own, whether the target's source is a single file this
// system can read. A python node's relation is declared in the project's
// ODCS contract file, whose repository path this system does not carry — only
// file_path for the contract's script entry — so the fixer must skip a
// python target rather than editing a file that cannot produce the fix.
//
// A per_node entry is emitted only for a two-claimant RELATION collision.
// An identity collision never gets one, regardless of claimant count: the
// only rename a fixer can express is an alias edit, which changes a node's
// resolved relation but never its unique_id, so no fix it could make
// would clear the collision — the same reasoning that already rules out a
// three-or-more-way relation collision, where fixing one claimant still
// leaves the relation claimed by the rest. A rename fix always targets
// one claimant against one competitor; with three or more relation
// claimants, fixing the target still leaves the relation claimed by the N-2
// competitors that were never named as "the other producer", so the release
// would fail again immediately on a fix that looked sufficient — and
// clearing an N-way collision would require N-1 independent PRs, proposed
// separately, to all merge together. Emitting no per_node entry means
// remediation builds no evidence and opens no trigger for that claim; it
// still appears in error_detail and failing_nodes, so an operator resolves
// it by hand. If every claim in the release is either an identity collision
// or a three-or-more-way relation collision, per_node is empty and nothing
// downstream fires.
//
// failing_nodes lists every claimant's own unique_id across every claim
// (deduplicated), not one entry per claim — a relation claim's claimants can
// carry different unique_ids (see DuplicateClaims), so a single shared id no
// longer identifies "the collision".
//
// repo/commit_sha describe only the project this release changed — each team
// ships its dbt or python jobs from its own repository, so there is no single
// checkout that contains every project's models. Target prefers the changed
// project's claimant, so in the common case per_node.file_path names a file in
// that same repo/commit_sha and the remediation agent can read it directly.
// When no claimant belongs to the changed project (a bootstrap release, or two
// other projects colliding while this release changed a third), the target
// claimant's source lives in a repository this event does not name, and the
// agent's read of repo@commit_sha for that path fails. That is expected: the
// agent proposes nothing rather than guessing at a file it cannot see, and
// error_detail already names every claimant with its path so an operator can
// resolve the collision by hand.
func rejectDuplicateTable(ctx context.Context, d *Deps, u uow.UnitOfWork, r *releasecheck.Check,
	releaseID string, claims []release.DuplicateClaim, now time.Time) error {

	detail := release.FormatDuplicateClaims(claims)

	seen := make(map[string]bool, len(claims))
	failing := make([]string, 0, len(claims))
	perNode := make([]ports.RejectedNode, 0, len(claims))
	for _, c := range claims {
		for _, cl := range c.Claimants {
			if !seen[cl.UniqueID] {
				seen[cl.UniqueID] = true
				failing = append(failing, cl.UniqueID)
			}
		}
		if c.Kind == release.CollisionIdentity {
			// No rename a fixer can express changes a unique_id, so no
			// fix could ever clear this — emit no per_node entry and
			// therefore no heal trigger.
			continue
		}
		if len(c.Claimants) != 2 {
			continue
		}
		target, other := c.Target(r.ChangedProject())
		perNode = append(perNode, ports.RejectedNode{
			NodeID:        target.UniqueID,
			Status:        "failed",
			Project:       target.ProjectName,
			FilePath:      target.OriginalFilePath,
			NodeType:      target.NodeType,
			RelationID:    c.RelationID,
			OtherProject:  other.ProjectName,
			OtherFilePath: other.OriginalFilePath,
		})
	}

	if err := r.Fail(string(pkg_model.RejectReasonDuplicateTable), detail, failing, now); err != nil {
		return fmt.Errorf("transition to rejected: %w", err)
	}

	payload, err := d.Rejections.Encode(ports.ReleaseRejection{
		Shape:         ports.RejectionShapeDuplicateTable,
		ReleaseID:     releaseID,
		Reason:        pkg_model.RejectReasonDuplicateTable,
		ErrorDetail:   detail,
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
	// The parse itself succeeded; the release is rejected on a topology
	// invariant, not on a malformed artifact.
	d.Telemetry.ReleaseParseCompleted(ctx, releaseID, true, r.StageDuration(releasecheck.StatusParsing))
	recordTerminalTelemetry(ctx, d, r, 0)
	return nil
}

// formatCrossProjectEdges renders offending edges as a human-readable string
// listing each node->upstream pair separated by commas, followed by an
// actionable hint naming the missing producing model.
func formatCrossProjectEdges(edges []release.CrossProjectEdge) string {
	parts := make([]string, 0, len(edges))
	for _, e := range edges {
		parts = append(parts, e.Node+"->"+e.Upstream)
	}
	return strings.Join(parts, ", ") +
		"; upstream is not produced by any project in this release — add the producing model"
}
