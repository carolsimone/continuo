package validation

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
)

// SettleNodeTerminal advances gated downstreams and runs the aggregate-emit gate
// after one node reaches a terminal outcome, all UNDER the per-release-check advisory
// lock so concurrent terminals serialize: a later terminal always observes the
// earlier (committed) outcome and can unblock a child both gate. Call it after
// the node's own terminal outcome is recorded and saved. completedNodeID/outcome
// describe the node that just terminated ("ok" unblocks ready downstreams;
// anything else skips the failed node's transitive blocked downstreams).
func SettleNodeTerminal(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	namespace uuid.UUID,
	check model.ReleaseCheckKey, completedNodeID, outcome string,
	now time.Time,
) error {
	cfg := validationEmit
	cfg.namespace = namespace
	if err := aggRepo.LockRelease(ctx, check, cfg.mode); err != nil {
		return fmt.Errorf("lock release for settle: %w", err)
	}
	skipped, err := propagateGating(ctx, depRepo, cfg.mode, check, completedNodeID, outcome, now)
	if err != nil {
		return fmt.Errorf("propagate gating: %w", err)
	}
	// Emit the live per-node projection for this settled node before the aggregate
	// gate. It carries only this node's outcome; release-controller upserts it into
	// the per_node_results read model so the UI count climbs as nodes finish.
	settled, err := depRepo.GetByReleaseNode(ctx, check, completedNodeID, cfg.mode)
	if err != nil {
		return fmt.Errorf("get settled node for projection: %w", err)
	}
	result := nodeResult{ReleaseID: check.ReleaseID, NodeID: completedNodeID, Status: settled.Outcome(),
		DBTLogURI: settled.DBTLogURI(), RunResultsURI: settled.DBTRunResultsURI(), AttemptID: bucketLogAttemptID(settled),
		Warnings: settled.Facts().Warnings}
	if took, ok := settled.RunDuration(); ok {
		result.DurationMS = took.Milliseconds()
	}
	// A failed node's detail is what its Job said of the failure: its log's
	// message, else what the worker said, such as a node file the stage-in
	// step found no object for, and, for a node stopped at its deadline, that
	// it was, then its log's message. The log's message is cut to its length
	// when recorded; the other message is short.
	if settled.Outcome() == "failed" {
		result.Detail = reports.FailureMessage(settled.Facts(), 0)
	}
	if err := emitPerNodeResult(ctx, outboxRepo, settled.TenantID(), result); err != nil {
		return err
	}
	// Nodes this failure skipped never run through SettleNodeTerminal on their own,
	// so they would otherwise never project a per-node result. Emit one per skipped
	// node with status "skipped", no URIs and no duration (they never ran), under
	// the settled node's tenant, which every node of the leg shares.
	// Release-controller records each result as it arrives and, once the terminal
	// (kind=complete) row shows up, decides from aggregate_status (a skipped node
	// has status != "ok", so it counts as failing).
	for _, skippedID := range skipped {
		if err := emitPerNodeResult(ctx, outboxRepo, settled.TenantID(),
			nodeResult{ReleaseID: check.ReleaseID, NodeID: skippedID, Status: "skipped"}); err != nil {
			return err
		}
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, cfg, check, now)
}

// emitPerNodeResult writes one settled node's row to the shared
// validation.result:v1 stream, stored under tenantID, the tenant of the leg
// (outbox.WrapTenant). "kind":"node" distinguishes it from the terminal
// "kind":"complete" row the same stream also carries, and its stage is
// release-controller's name of the leg in its read model. The row gets its own
// distinct AggregateID (uuid.New()) rather than sharing the terminal
// "kind":"complete" row's deterministic id. The outbox publishes the rows of
// one (aggregate_type, aggregate_id) lane in creation order, and a row that
// fails to publish holds back every younger row of its lane until it publishes
// on a retry or is dead-lettered; a distinct id per emit keeps one per-node row
// waiting out a retry from delaying the other per-node rows or the terminal.
// Strict ordering ahead of the terminal is not required because (a)
// release-controller's promote/reject decision reads only aggregate_status,
// which is order-independent, and (b) in the normal case the per-node rows and
// the terminal are all still pending together and flush in one
// created_at-ordered outbox batch anyway. The projection itself is an
// idempotent last-write upsert keyed by node_id, so out-of-order per-node
// delivery is harmless on its own.
//
// Residual: only a transient XADD failure of one per-node row that happens to
// race a rejection could omit that node from the reject audit trail — the
// promote/reject decision itself is still correct since it derives from
// aggregate_status, not from the per-node stream. Acceptable.
func emitPerNodeResult(ctx context.Context, outboxRepo outbox.Repository, tenantID string, result nodeResult) error {
	body, err := json.Marshal(struct {
		Kind  string `json:"kind"`
		Stage string `json:"stage"`
		nodeResult
	}{"node", string(model.ModeValidation), result})
	if err != nil {
		return fmt.Errorf("marshal per-node projection: %w", err)
	}
	stored, err := outbox.WrapTenant(tenantID, body)
	if err != nil {
		return fmt.Errorf("store per-node projection under its tenant: %w", err)
	}
	if err := outboxRepo.Create(ctx, &outbox.Entry{
		AggregateType: "release",
		AggregateID:   uuid.New(),
		EventType:     EventTypeValidationNodeResult,
		Payload:       stored,
		StreamName:    streams.ValidationResultV1,
	}); err != nil {
		return fmt.Errorf("create per-node projection row: %w", err)
	}
	return nil
}

// SettleLegNodeTerminal settles a node of the release check leg mode
// (validation, seed build or compile) after it reaches a terminal outcome:
// SettleNodeTerminal, SettleSeedBuildNodeTerminal or
// SettleCompileNodeTerminal. Another mode is an error.
func SettleLegNodeTerminal(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	mode model.Mode,
	check model.ReleaseCheckKey, completedNodeID, outcome string,
	now time.Time,
) error {
	switch mode {
	case model.ModeValidation:
		return SettleNodeTerminal(ctx, depRepo, outboxRepo, aggRepo, DedupNamespace, check, completedNodeID, outcome, now)
	case model.ModeSeedBuild:
		return SettleSeedBuildNodeTerminal(ctx, depRepo, outboxRepo, aggRepo, check, completedNodeID, outcome, now)
	case model.ModeCompile:
		return SettleCompileNodeTerminal(ctx, depRepo, outboxRepo, aggRepo, check, completedNodeID, outcome, now)
	case model.ModeTableCheck:
		return settleRootLegNodeTerminal(ctx, depRepo, outboxRepo, aggRepo, tableCheckEmit, check, completedNodeID, outcome, now)
	default:
		return fmt.Errorf("settle a leg's node: %s is no release check leg", mode)
	}
}

// SettleSeedBuildNodeTerminal settles a seed-build node after it reaches a
// terminal outcome. Seeds are flat roots with no in-leg upstreams, so there is
// no gating to propagate (propagateGating over the mode=seed_build rows finds no
// blocked rows and no upstream edges — it is a no-op); the settle is just the
// aggregate-emit gate under the per-(release check, seed-build) advisory lock. It emits
// seed.build.completed:v1 once every mode=seed_build row for the release settles.
func SettleSeedBuildNodeTerminal(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	check model.ReleaseCheckKey, completedNodeID, outcome string,
	now time.Time,
) error {
	if err := aggRepo.LockRelease(ctx, check, seedBuildEmit.mode); err != nil {
		return fmt.Errorf("lock release for seed-build settle: %w", err)
	}
	// No-op over flat seed roots, but kept for symmetry and to defend against a
	// future seed dependency edge: it only ever transitions blocked rows. Seeds
	// project no per-node stream, so any skipped IDs it returns are ignored.
	if _, err := propagateGating(ctx, depRepo, seedBuildEmit.mode, check, completedNodeID, outcome, now); err != nil {
		return fmt.Errorf("propagate seed-build gating: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, seedBuildEmit, check, now)
}

// SettleCompileNodeTerminal settles a compile node after it reaches a terminal
// outcome. Compile is a single root node (no in-leg upstreams) so there is no
// gating to propagate; the settle is just the aggregate-emit gate under the
// per-(release check, compile) advisory lock. It emits compile.completed:v1 once the
// mode=compile row for the release settles.
func SettleCompileNodeTerminal(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	check model.ReleaseCheckKey, completedNodeID, outcome string,
	now time.Time,
) error {
	if err := aggRepo.LockRelease(ctx, check, compileEmit.mode); err != nil {
		return fmt.Errorf("lock release for compile settle: %w", err)
	}
	// Compile is a single root — no gating to propagate, but kept for symmetry.
	// It projects no per-node stream, so any skipped IDs it returns are ignored.
	if _, err := propagateGating(ctx, depRepo, compileEmit.mode, check, completedNodeID, outcome, now); err != nil {
		return fmt.Errorf("propagate compile gating: %w", err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, compileEmit, check, now)
}

// propagateGating advances the gated downstream rows after one node terminates.
// On success: every blocked row whose in-set upstreams are now ALL satisfied
// (outcome="ok") is Unblocked to pending. On failure: every blocked row
// transitively downstream of the failed node is Skipped — it can never be
// validated. Readiness/reachability is computed in Go over the release's rows;
// transitions go through the guarded aggregate methods, one Save per change.
//
// It returns the node IDs it actually transitioned to skipped (the failure
// branch only; the success branch skips nothing). These nodes never run through
// SettleNodeTerminal on their own, so the validation-leg caller is responsible
// for emitting their per-node projection rows.
func propagateGating(ctx context.Context, repo repository.DeploymentRepository, mode model.Mode, check model.ReleaseCheckKey, completedNode, outcome string, now time.Time) (skipped []string, err error) {
	rows, err := repo.ListValidationByRelease(ctx, check, mode)
	if err != nil {
		return nil, fmt.Errorf("list validation by release: %w", err)
	}
	byNode := make(map[string]*model.Deployment, len(rows))
	for _, d := range rows {
		byNode[d.NodeID()] = d
	}

	if outcome != "ok" {
		children := childIndex(rows)
		for _, victim := range reachable(children, completedNode) {
			d := byNode[victim]
			if d != nil && d.Status() == model.StatusBlocked {
				if err := d.Skip("upstream "+completedNode+" failed validation", now); err != nil {
					return nil, fmt.Errorf("skip %s: %w", victim, err)
				}
				if err := repo.Save(ctx, d); err != nil {
					return nil, fmt.Errorf("save skipped %s: %w", victim, err)
				}
				skipped = append(skipped, victim)
			}
		}
		return skipped, nil
	}

	okOutcome := func(id string) bool {
		d := byNode[id]
		return d != nil && d.Outcome() == "ok"
	}
	for _, d := range rows {
		if d.Status() != model.StatusBlocked {
			continue
		}
		ups := d.ValidationCommand().UpstreamNodeIDs
		allOK := true
		for _, up := range ups {
			if !okOutcome(up) {
				allOK = false
				break
			}
		}
		if allOK {
			if err := d.Unblock(now); err != nil {
				return nil, fmt.Errorf("unblock %s: %w", d.NodeID(), err)
			}
			if err := repo.Save(ctx, d); err != nil {
				return nil, fmt.Errorf("save unblocked %s: %w", d.NodeID(), err)
			}
		}
	}
	return nil, nil
}

// childIndex maps each node to the in-set nodes that declare it as an upstream.
func childIndex(rows []*model.Deployment) map[string][]string {
	children := map[string][]string{}
	for _, d := range rows {
		for _, up := range d.ValidationCommand().UpstreamNodeIDs {
			children[up] = append(children[up], d.NodeID())
		}
	}
	return children
}

// reachable returns all nodes strictly downstream of root (BFS over children),
// excluding root itself.
func reachable(children map[string][]string, root string) []string {
	seen := map[string]bool{}
	queue := append([]string{}, children[root]...)
	var out []string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if seen[cur] {
			continue
		}
		seen[cur] = true
		out = append(out, cur)
		queue = append(queue, children[cur]...)
	}
	return out
}

// settleRootLegNodeTerminal settles a node of a leg whose nodes have no in-leg
// upstreams, such as a project's table check: under the per-(release check, leg)
// advisory lock it emits the leg's result once every row of the leg settles.
func settleRootLegNodeTerminal(
	ctx context.Context,
	depRepo repository.DeploymentRepository,
	outboxRepo outbox.Repository,
	aggRepo repository.ValidationAggregateRepository,
	cfg emitConfig,
	check model.ReleaseCheckKey, completedNodeID, outcome string,
	now time.Time,
) error {
	if err := aggRepo.LockRelease(ctx, check, cfg.mode); err != nil {
		return fmt.Errorf("lock release for %s settle: %w", cfg.mode, err)
	}
	if _, err := propagateGating(ctx, depRepo, cfg.mode, check, completedNodeID, outcome, now); err != nil {
		return fmt.Errorf("propagate %s gating: %w", cfg.mode, err)
	}
	return emitAggregateIfComplete(ctx, depRepo, outboxRepo, aggRepo, cfg, check, now)
}
