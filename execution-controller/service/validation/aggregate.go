// Package validation holds the shared, infrastructure-free gate that emits the
// per-release validation.result:v1 (kind=complete) aggregate once every
// mode=validation node for a release has reached a terminal outcome. It is
// used by two call sites:
// the deploy dispatcher (when a node fails AT dispatch) and outcomes.Recorder
// (when a node's attempt ends after dispatch, via the observer).
// Both must run identical logic and share one immutable dedup namespace, so the
// gate lives here, depending only on domain ports and pkg primitives — never on
// any adapters/* package.
package validation

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
)

// EventTypeValidationCompleted is the canonical outbox event_type string for
// the validation.result:v1 (kind=complete) aggregate event. Defined here
// (service layer) so both the emit site (aggregate.go) and the publisher
// adapter (adapters/publisher) share one source of truth without requiring
// the service to import an adapter.
const EventTypeValidationCompleted = "validation_completed"

// EventTypeSeedBuildCompleted is the canonical outbox event_type string for
// the seed.build.completed:v1 aggregate event.
const EventTypeSeedBuildCompleted = "seed_build_completed"

// EventTypeCompileCompleted is the canonical outbox event_type string for
// the compile.completed:v1 aggregate event.
const EventTypeCompileCompleted = "compile_completed"

// EventTypeValidationNodeResult is the outbox event_type for the per-node
// validation projection row ("kind":"node") on the shared validation.result:v1
// stream, emitted once per node as it settles. It feeds release-controller's
// live per-node read model only; the promote/reject decision derives from the
// same stream's terminal "kind":"complete" row.
const EventTypeValidationNodeResult = "validation_node_result"

// DedupNamespace seeds the deterministic aggregate_id for a release's
// validation.result:v1 (kind=complete) outbox row so a re-emission (e.g. a retried batch that
// re-wins the sentinel after a crash between INSERT and commit) deduplicates to
// one published event in the consumer. IMMUTABLE: changing it would let an
// already-published aggregate re-publish under a new id. This is the single
// source of the namespace for every validation emit call site.
var DedupNamespace = uuid.MustParse("e2a9c7d4-3f1b-4a8e-9c5d-1b6f0a2e8d7c")

// SeedBuildDedupNamespace is the seed-build leg's equivalent of DedupNamespace.
// It MUST be distinct from DedupNamespace so the seed-build and validation legs
// of one release derive different outbox aggregate_ids (they share release_id);
// the consumer-side dedup then treats the two legs' emissions independently.
// IMMUTABLE for the same reason as DedupNamespace.
var SeedBuildDedupNamespace = uuid.MustParse("b7f3d1a8-6c20-4e9d-8a14-2f5e0c9b4a13")

// CompileDedupNamespace is the compile leg's equivalent of DedupNamespace.
// It MUST be distinct from both DedupNamespace (validation) and
// SeedBuildDedupNamespace (seed-build) so the three legs of one release derive
// different outbox aggregate_ids (they share release_id); the consumer-side
// dedup then treats the three legs' emissions independently.
// IMMUTABLE for the same reason as DedupNamespace.
var CompileDedupNamespace = uuid.MustParse("c4e2a1f7-8b3d-4c9e-a0f1-5d8b2c7e4a91")

// emitConfig parametrizes the shared aggregate-emit gate per leg. The validation
// and seed-build legs share one machinery and one sentinel table, differing only
// in the stream/event they publish, the dedup namespace, the payload shape, and
// the mode the repo scopes its counts/lists to.
type emitConfig struct {
	streamName string
	eventType  string
	namespace  uuid.UUID
	mode       model.Mode
}

var validationEmit = emitConfig{
	streamName: streams.ValidationResultV1,
	eventType:  EventTypeValidationCompleted,
	namespace:  DedupNamespace,
	mode:       model.ModeValidation,
}

var seedBuildEmit = emitConfig{
	streamName: streams.SeedBuildCompletedV1,
	eventType:  EventTypeSeedBuildCompleted,
	namespace:  SeedBuildDedupNamespace,
	mode:       model.ModeSeedBuild,
}

// compileEmit is the compile leg's emitConfig. It emits compile.completed:v1
// once the per-release compile node settles, scoped to ModeCompile so it never
// interferes with the co-existing validation/seed-build legs of the same release.
var compileEmit = emitConfig{
	streamName: streams.CompileCompletedV1,
	eventType:  EventTypeCompileCompleted,
	namespace:  CompileDedupNamespace,
	mode:       model.ModeCompile,
}

// EmitValidationAggregateIfComplete emits validation.result:v1 (kind=complete)
// for releaseID once every mode=validation row for that release has reached a terminal
// outcome. It is a no-op while any node is still pending. It first takes a
// per-release transaction advisory lock so the count -> claim -> emit sequence
// is serialized across concurrent transactions, then the sentinel ClaimEmission
// ensures exactly one of the racing callers writes the outbox row; losers return
// without emitting. Together they make emission exactly-once — never zero, never
// double. The aggregate_status is "ok" iff every per-node outcome is "ok".
//
// It runs inside the caller's transaction (the dispatch tx or the
// node-completed UoW); the advisory lock auto-releases at that transaction's
// commit/rollback.
//
// namespace is passed in (rather than read from the package var directly) so the
// caller threads the single immutable source explicitly; pass DedupNamespace.
func EmitValidationAggregateIfComplete(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	namespace uuid.UUID,
	releaseID string,
	now time.Time,
) error {
	cfg := validationEmit
	cfg.namespace = namespace // caller threads the single immutable source explicitly
	// Serialize the whole count -> claim -> emit sequence per (release, leg).
	// Without this lock, two overlapping last-node terminals (e.g. the
	// dispatcher's FailValidation-at-dispatch path racing outcomes.Recorder's
	// settle, or two replicas) can each read the other node as still pending
	// under READ COMMITTED and both no-op, leaving the release hung in
	// "validating" with no aggregate emitted. The advisory lock is
	// transaction-scoped: the second caller blocks here until the first
	// commits, then sees pending==0 and either wins the sentinel or loses cleanly.
	if err := aggRepo.LockRelease(ctx, releaseID, cfg.mode); err != nil {
		return fmt.Errorf("lock release for aggregate gate: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, cfg, releaseID, now)
}

// EmitSeedBuildAggregateIfComplete is the seed-build leg's equivalent of
// EmitValidationAggregateIfComplete: it emits seed.build.completed:v1 for
// releaseID once every mode=seed_build row for that release has reached a
// terminal outcome, scoped entirely to ModeSeedBuild so a co-existing validation
// leg for the same release never affects it. Seeds are flat roots (no in-leg
// upstreams), so there is no gating to propagate — the gate is just
// count -> claim -> emit under the per-(release, leg) advisory lock. Unlike the
// validation aggregate, the emission does NOT trigger any candidate-schema
// teardown: the candidate schema must survive into the validation leg.
func EmitSeedBuildAggregateIfComplete(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	releaseID string,
	now time.Time,
) error {
	if err := aggRepo.LockRelease(ctx, releaseID, seedBuildEmit.mode); err != nil {
		return fmt.Errorf("lock release for seed-build aggregate gate: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, seedBuildEmit, releaseID, now)
}

// emitAggregateIfComplete is the post-lock body of the aggregate-emit gate. It
// assumes the per-release advisory lock is ALREADY held (taken by the public
// wrapper or by SettleNodeTerminal) and must never take it itself, so a settle
// that already locked once does not double-lock. It counts pending nodes, claims
// the emission sentinel, and writes the outbox row for the leg's completion
// event (validation.result:v1 kind=complete, seed.build.completed:v1, or
// compile.completed:v1).
func emitAggregateIfComplete(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	cfg emitConfig,
	releaseID string,
	now time.Time,
) error {
	pending, err := depRepo.PendingValidationCount(ctx, releaseID, cfg.mode)
	if err != nil {
		return fmt.Errorf("pending %s count: %w", cfg.mode, err)
	}
	if pending > 0 {
		return nil
	}

	won, err := aggRepo.ClaimEmission(ctx, releaseID, cfg.mode, now)
	if err != nil {
		return fmt.Errorf("claim %s aggregate emission: %w", cfg.mode, err)
	}
	if !won {
		return nil
	}

	results, err := depRepo.ListValidationResults(ctx, releaseID, cfg.mode)
	if err != nil {
		return fmt.Errorf("list %s results: %w", cfg.mode, err)
	}
	if len(results) == 0 {
		return fmt.Errorf("the %s leg of release %s has no settled node to report", cfg.mode, releaseID)
	}

	perNode := make([]map[string]any, 0, len(results))
	aggregate := "ok"
	for _, r := range results {
		node := map[string]any{
			"node_id": r.NodeID(),
			"status":  r.Outcome(),
		}
		if uri := r.DBTLogURI(); uri != "" { // omitempty: absent when no log was produced
			node["dbt_log_uri"] = uri
		}
		if uri := r.DBTRunResultsURI(); uri != "" { // omitempty: absent when no structured block
			node["run_results_uri"] = uri
		}
		if fc := r.FailedContainer(); fc != "" { // omitempty: only the compile leg ever sets this
			node["failed_container"] = fc
		}
		if f := pkgevents.DependentsCheckFindingsOf(r.Facts().DependentsCheck); f != nil { // omitempty: only a seed whose pod ran a dependents check
			node["dependents_check"] = f
		}
		if took, ok := r.RunDuration(); ok { // omitempty: absent for a node whose Job never started
			node["duration_ms"] = took.Milliseconds()
		}
		perNode = append(perNode, node)
		if r.Outcome() != "ok" {
			aggregate = "failed"
		}
	}

	// Every node of a leg came from one leg request, so they share its
	// candidate schema and its tenant.
	first := results[0]
	result := aggregatePayload(cfg.mode, releaseID, perNode, aggregate, first.ValidationCommand().CandidateSchema)
	// Only an attempt whose team containers run continuo-dbt keeps the
	// outdated base image reason (Deployment.Observe), so only a seed-build or
	// a compile leg of a fix's release check gets a detail.
	if detail := outdatedBaseImageDetail(results); detail != "" {
		result["error_detail"] = detail
	}
	body, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal aggregate payload: %w", err)
	}
	payload, err := outbox.WrapTenant(first.TenantID(), body)
	if err != nil {
		return fmt.Errorf("store the %s result of release %s under its tenant: %w", cfg.mode, releaseID, err)
	}

	aggID := uuid.NewSHA1(cfg.namespace, []byte("release:"+releaseID))
	return outboxRepo.Create(ctx, &outbox.Entry{
		AggregateType: "release",
		AggregateID:   aggID,
		EventType:     cfg.eventType,
		Payload:       payload,
		StreamName:    cfg.streamName,
	})
}

// outdatedBaseImageDetail is the error detail of a seed-build or compile leg
// when a node's team image has a dbt base image too old for continuo-dbt (a
// seed of a fix's release check, or the project its compile builds): no log of
// such a node names the version to rebuild on, so the detail, which
// release-controller records on the release check in place of its own summary,
// gives each such message once, after the nodes it concerns, then names the
// nodes that failed another way. It is empty when no node failed so. Nodes are
// named in sorted order, whatever order results come in, at most maxNamedNodes
// at a time.
func outdatedBaseImageDetail(results []*model.Deployment) string {
	nodesByMessage := map[string][]string{}
	var others []string
	for _, r := range results {
		switch msg, ok := r.Facts().OutdatedBaseImageMessage(); {
		case ok:
			nodesByMessage[msg] = append(nodesByMessage[msg], r.NodeID())
		case r.Outcome() != "ok":
			others = append(others, r.NodeID())
		}
	}
	if len(nodesByMessage) == 0 {
		return ""
	}
	parts := make([]string, 0, len(nodesByMessage)+1)
	for msg, nodes := range nodesByMessage {
		parts = append(parts, nameNodes(nodes)+": "+msg)
	}
	slices.Sort(parts)
	switch len(others) {
	case 0:
	case 1:
		parts = append(parts, nameNodes(others)+": failed another way, see its log")
	default:
		parts = append(parts, nameNodes(others)+": failed another way, see their logs")
	}
	return strings.Join(parts, "; ")
}

// maxNamedNodes is how many nodes an error detail names before it counts the
// rest, as release-controller's own summary of a failed seed build does.
const maxNamedNodes = 5

// nameNodes names nodes in sorted order, the first maxNamedNodes of them and
// then how many more there are ("a, b, c, d, e and 2 more").
func nameNodes(nodes []string) string {
	slices.Sort(nodes)
	named := strings.Join(nodes[:min(maxNamedNodes, len(nodes))], ", ")
	if rest := len(nodes) - maxNamedNodes; rest > 0 {
		named += fmt.Sprintf(" and %d more", rest)
	}
	return named
}

// aggregatePayload builds the leg-specific completion payload. The validation
// leg shares its stream with the per-node projection (both publish to
// validation.result:v1), so its payload carries "kind":"complete" to
// distinguish it from a per-node "kind":"node" row; the rest is just the
// decision ({release_id, aggregate_status, candidate_schema}) — per-node
// content is projected into release-controller's read model incrementally by
// the "kind":"node" rows, so the terminal event does not re-carry it. The
// seed-build leg uses release-controller's HandleSeedBuildResult contract
// ({release_id, status, per_node, candidate_schema}, plus error_detail when a
// team image's dbt base image is too old; it reads release_id, status,
// per_node and error_detail) on its own dedicated stream, so it carries no
// "kind" field. The compile leg shares the seed-build shape:
// release-controller's HandleCompileResultInput reads release_id + status under
// the "status" key, so compile MUST emit "status" (not "aggregate_status") —
// otherwise the consumer decodes Status as "" and treats every compile (even a
// successful one) as a failure, rejecting the release.
func aggregatePayload(mode model.Mode, releaseID string, perNode []map[string]any, aggregate, candidateSchema string) map[string]any {
	if mode == model.ModeSeedBuild || mode == model.ModeCompile {
		return map[string]any{
			"release_id":       releaseID,
			"status":           aggregate,
			"per_node":         perNode,
			"candidate_schema": candidateSchema,
		}
	}
	return map[string]any{
		"kind":             "complete",
		"release_id":       releaseID,
		"aggregate_status": aggregate,
		"candidate_schema": candidateSchema,
	}
}

// perNodeResultPayload builds one settled node's row on the shared
// validation.result:v1 stream. "kind":"node" distinguishes it from the
// terminal "kind":"complete" aggregate row the same stream also carries. URIs
// are omitted when empty (omitempty parity with the aggregate event), and so is
// duration_ms when it is 0: a node that never ran, or a skipped one, has no run
// time to report, and a node whose measured run is under a millisecond has a
// value that rounds down to 0.
func perNodeResultPayload(releaseID, nodeID, status, dbtLogURI, runResultsURI string, durationMS int64) map[string]any {
	p := map[string]any{
		"kind":       "node",
		"release_id": releaseID,
		"stage":      string(model.ModeValidation), // == "validation", release-controller's read-model stage label
		"node_id":    nodeID,
		"status":     status,
	}
	if dbtLogURI != "" {
		p["dbt_log_uri"] = dbtLogURI
	}
	if runResultsURI != "" {
		p["run_results_uri"] = runResultsURI
	}
	if durationMS > 0 {
		p["duration_ms"] = durationMS
	}
	return p
}
