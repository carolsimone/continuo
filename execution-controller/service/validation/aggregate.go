// Package validation holds the shared, infrastructure-free gate that emits the
// per-release-check validation.result:v1 (kind=complete) aggregate once every
// mode=validation node for a release has reached a terminal outcome. It is
// used by two call sites:
// the deploy dispatcher (when a node fails AT dispatch) and outcomes.Recorder
// (when a node's attempt ends after dispatch, from the worker's exit record).
// Both must run identical logic and share one immutable dedup namespace, so the
// gate lives here, depending only on domain ports and pkg primitives — never on
// any adapters/* package.
package validation

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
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

// EventTypeTableCheckCompleted is the canonical outbox event_type string for
// the table.check.completed:v1 aggregate event.
const EventTypeTableCheckCompleted = "table_check_completed"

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
// SeedBuildDedupNamespace (seed-build) so the legs of one release derive
// different outbox aggregate_ids (they share release_id); the consumer-side
// dedup then treats the legs' emissions independently.
// IMMUTABLE for the same reason as DedupNamespace.
var CompileDedupNamespace = uuid.MustParse("c4e2a1f7-8b3d-4c9e-a0f1-5d8b2c7e4a91")

// TableCheckDedupNamespace is the table check leg's equivalent of
// DedupNamespace, distinct from every other leg's so the legs of one release
// derive different outbox aggregate_ids. IMMUTABLE for the same reason as
// DedupNamespace.
var TableCheckDedupNamespace = uuid.MustParse("5b8e2c41-9d7a-4f3e-b6c0-8a1d2e4f6b93")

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
// once the per-release-check compile node settles, scoped to ModeCompile so it never
// interferes with the co-existing validation/seed-build legs of the same release.
var compileEmit = emitConfig{
	streamName: streams.CompileCompletedV1,
	eventType:  EventTypeCompileCompleted,
	namespace:  CompileDedupNamespace,
	mode:       model.ModeCompile,
}

// tableCheckEmit is the table check leg's emitConfig. It emits
// table.check.completed:v1 once every mode=table_check row of the release
// settles.
var tableCheckEmit = emitConfig{
	streamName: streams.TableCheckCompletedV1,
	eventType:  EventTypeTableCheckCompleted,
	namespace:  TableCheckDedupNamespace,
	mode:       model.ModeTableCheck,
}

// EmitValidationAggregateIfComplete emits validation.result:v1 (kind=complete)
// for the release check check once every mode=validation row of it has reached a terminal
// outcome. It is a no-op while any node is still pending. It first takes a
// per-release-check transaction advisory lock so the count -> claim -> emit sequence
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
	check model.ReleaseCheckKey,
	now time.Time,
) error {
	cfg := validationEmit
	cfg.namespace = namespace // caller threads the single immutable source explicitly
	// Serialize the whole count -> claim -> emit sequence per (release check, leg).
	// Without this lock, two overlapping last-node terminals (e.g. the
	// dispatcher's fail-before-start path (FailLegBeforeStart) racing outcomes.Recorder's
	// settle, or two replicas) can each read the other node as still pending
	// under READ COMMITTED and both no-op, leaving the release hung in
	// "validating" with no aggregate emitted. The advisory lock is
	// transaction-scoped: the second caller blocks here until the first
	// commits, then sees pending==0 and either wins the sentinel or loses cleanly.
	if err := aggRepo.LockRelease(ctx, check, cfg.mode); err != nil {
		return fmt.Errorf("lock release for aggregate gate: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, cfg, check, now)
}

// EmitSeedBuildAggregateIfComplete is the seed-build leg's equivalent of
// EmitValidationAggregateIfComplete: it emits seed.build.completed:v1 for
// the release check check once every mode=seed_build row of it has reached a
// terminal outcome, scoped entirely to ModeSeedBuild so a co-existing validation
// leg for the same release never affects it. Seeds are flat roots (no in-leg
// upstreams), so there is no gating to propagate — the gate is just
// count -> claim -> emit under the per-(release check, leg) advisory lock. Unlike the
// validation aggregate, the emission does NOT trigger any candidate-schema
// teardown: the candidate schema must survive into the validation leg.
func EmitSeedBuildAggregateIfComplete(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	check model.ReleaseCheckKey,
	now time.Time,
) error {
	if err := aggRepo.LockRelease(ctx, check, seedBuildEmit.mode); err != nil {
		return fmt.Errorf("lock release for seed-build aggregate gate: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, seedBuildEmit, check, now)
}

// emitAggregateIfComplete is the post-lock body of the aggregate-emit gate. It
// assumes the per-release-check advisory lock is ALREADY held (taken by the public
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
	check model.ReleaseCheckKey,
	now time.Time,
) error {
	return emitAggregate(ctx, depRepo, outboxRepo, aggRepo, cfg, check, SchemaFailure{}, now)
}

// failureFields are the failures of a leg's Job that no change of a project's
// code fixes and no later try passes, each with the field of the leg's result
// that says so: a recipe the worker refused by a rule of its settings, and a
// container killed at its memory limit. Of two in one leg the first of the list
// is told.
var failureFields = []struct {
	is    func(pkgmodel.FailureReason) bool
	field string
}{
	{func(r pkgmodel.FailureReason) bool { return r == pkgmodel.FailureReasonRecipeRefused }, "recipe_refused"},
	{model.KilledForMemory, "job_out_of_memory"},
}

// decidingFailure is the field of failureFields a leg's settled nodes give its
// result, and the worker's sentence of the node that gave it, the one with the
// lowest id of those that failed for its reason; both empty when no node did.
func decidingFailure(results []*model.Deployment) (field, sentence string) {
	for _, f := range failureFields {
		var node *model.Deployment
		for _, r := range results {
			if r.Outcome() != "ok" && f.is(r.Facts().Reason) && (node == nil || r.NodeID() < node.NodeID()) {
				node = r
			}
		}
		if node != nil {
			return f.field, node.Facts().Message
		}
	}
	return "", ""
}

// emitAggregate is emitAggregateIfComplete for a leg whose candidate schema
// could not be created when schemaFailure names the schema Job's message: the
// result then says so (candidate_schema_not_created, and the field of
// failureFields the schema Job's reason has) and carries the message as its
// error_detail. Otherwise a leg one of whose nodes failed for a reason of
// failureFields says so and carries that node's sentence as its error_detail
// (decidingFailure).
func emitAggregate(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	cfg emitConfig,
	check model.ReleaseCheckKey, schemaFailure SchemaFailure,
	now time.Time,
) error {
	pending, err := depRepo.PendingValidationCount(ctx, check, cfg.mode)
	if err != nil {
		return fmt.Errorf("pending %s count: %w", cfg.mode, err)
	}
	if pending > 0 {
		return nil
	}

	won, err := aggRepo.ClaimEmission(ctx, check, cfg.mode, now)
	if err != nil {
		return fmt.Errorf("claim %s aggregate emission: %w", cfg.mode, err)
	}
	if !won {
		return nil
	}

	results, err := depRepo.ListValidationResults(ctx, check, cfg.mode)
	if err != nil {
		return fmt.Errorf("list %s results: %w", cfg.mode, err)
	}
	if len(results) == 0 {
		return fmt.Errorf("the %s leg of release %s has no settled node to report", cfg.mode, check)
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
		if id := bucketLogAttemptID(r); id != "" { // omitempty: absent when the attempt wrote no log to the customer's bucket
			node["attempt_id"] = id
		}
		if fc := r.FailedContainer(); fc != "" { // omitempty: only the compile leg ever sets this
			node["failed_container"] = fc
			if reason := r.Facts().Reason; model.NamedByContainer(reason) { // omitempty: only when the failed container named why
				node["failure_reason"] = string(reason)
			}
		}
		if f := pkgevents.DependentsCheckFindingsOf(r.Facts().DependentsCheck); f != nil { // omitempty: only a seed whose pod ran a dependents check
			node["dependents_check"] = f
		}
		if took, ok := r.RunDuration(); ok { // omitempty: absent for a node whose Job never started
			node["duration_ms"] = took.Milliseconds()
		}
		if cfg.mode == model.ModeTableCheck {
			// A project's answer, table by table, and, for a Job that could not
			// answer, its failure message, as in a validation node's own row.
			node["tables"] = tableAnswers(r.Facts().Tables)
			if message := reports.FailureMessage(r.Facts(), 0); r.Outcome() != "ok" && message != "" {
				node["error_detail"] = message
			}
		}
		perNode = append(perNode, node)
		if r.Outcome() != "ok" {
			aggregate = "failed"
		}
	}

	// Every node of a leg came from one leg request, so they share its
	// candidate schema and its tenant.
	first := results[0]
	result := aggregatePayload(cfg.mode, check.ReleaseID, perNode, aggregate, first.ValidationCommand().CandidateSchema)
	if schemaFailure.Message != "" {
		// Every node was skipped, so the leg already failed; the result says
		// why no node ran.
		result["candidate_schema_not_created"] = true
		result["error_detail"] = schemaFailure.Message
		for _, f := range failureFields {
			if f.is(schemaFailure.Reason) {
				result[f.field] = true
			}
		}
	} else if field, sentence := decidingFailure(results); field != "" {
		// No log says why the worker refused a recipe or which limit a killed
		// container passed, so the result does.
		result[field] = true
		result["error_detail"] = sentence
	}
	body, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("marshal aggregate payload: %w", err)
	}
	payload, err := outbox.WrapTenant(check.TenantID, body)
	if err != nil {
		return fmt.Errorf("store the %s result of release %s under its tenant: %w", cfg.mode, check, err)
	}

	aggID := uuid.NewSHA1(cfg.namespace, []byte("release:"+check.String()))
	return outboxRepo.Create(ctx, &outbox.Entry{
		AggregateType: "release",
		AggregateID:   aggID,
		EventType:     cfg.eventType,
		Payload:       payload,
		StreamName:    cfg.streamName,
	})
}

// aggregatePayload builds the leg-specific completion payload. The validation
// leg shares its stream with the per-node projection (both publish to
// validation.result:v1), so its payload carries "kind":"complete" to
// distinguish it from a per-node "kind":"node" row; the rest is just the
// decision ({release_id, aggregate_status, candidate_schema}) — per-node
// content is projected into release-controller's read model incrementally by
// the "kind":"node" rows, so the terminal event does not re-carry it. The
// seed-build leg uses release-controller's HandleSeedBuildResult contract
// ({release_id, status, per_node, candidate_schema}; it reads release_id,
// status, per_node and an optional error_detail, which this payload leaves
// out) on its own dedicated stream, so it carries no "kind" field. The compile leg shares the seed-build shape:
// release-controller's HandleCompileResultInput reads release_id + status under
// the "status" key, so compile MUST emit "status" (not "aggregate_status") —
// otherwise the consumer decodes Status as "" and treats every compile (even a
// successful one) as a failure, rejecting the release.
func aggregatePayload(mode model.Mode, releaseID string, perNode []map[string]any, aggregate, candidateSchema string) map[string]any {
	if mode == model.ModeTableCheck {
		return map[string]any{"release_id": releaseID, "status": aggregate, "per_node": perNode}
	}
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
// value that rounds down to 0. detail, what a failed node's Job said of the
// failure (its result block's message, such as a seed check's refusal), is
// omitted when empty. attempt_id names the node's attempt when it wrote its
// log to the customer's bucket (bucketLogAttemptID), and is omitted otherwise.
func perNodeResultPayload(releaseID, nodeID, status, dbtLogURI, runResultsURI, attemptID string, durationMS int64, detail string) map[string]any {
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
	if attemptID != "" {
		p["attempt_id"] = attemptID
	}
	if durationMS > 0 {
		p["duration_ms"] = durationMS
	}
	if detail != "" {
		p["detail"] = detail
	}
	return p
}

// tableAnswers renders a table check Job's answer for its leg's result:
// always an array, empty for a Job that printed none.
func tableAnswers(in []model.TableAnswer) []pkgevents.TableAnswer {
	out := make([]pkgevents.TableAnswer, len(in))
	for i, t := range in {
		out[i] = pkgevents.TableAnswer(t)
	}
	return out
}

// legResultEmits names the emit configuration of each release check leg, by its
// mode (model.LegModes).
var legResultEmits = map[model.Mode]emitConfig{
	model.ModeValidation: validationEmit,
	model.ModeSeedBuild:  seedBuildEmit,
	model.ModeCompile:    compileEmit,
	model.ModeTableCheck: tableCheckEmit,
}

// LegResultEventTypes lists the outbox event types of every leg's result, in
// the order of model.LegModes, then the validation leg's per-node rows: the
// rows the outbox publisher renders as leg results.
func LegResultEventTypes() []string {
	out := make([]string, 0, len(legResultEmits)+1)
	for _, mode := range model.LegModes() {
		if cfg, ok := legResultEmits[mode]; ok {
			out = append(out, cfg.eventType)
		}
	}
	return append(out, EventTypeValidationNodeResult)
}

// bucketLogAttemptID is the id of the attempt d, as a leg's result names it
// (attempt_id), when the attempt wrote its full log to the customer's bucket:
// the ui reads that log through the worker by this id (ReadLog). It is empty
// for an attempt that wrote no log there, such as one whose Job never
// started.
func bucketLogAttemptID(d *model.Deployment) string {
	if d.Facts().CustomerLog == "" {
		return ""
	}
	return d.ID().String()
}
