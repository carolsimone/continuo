package handlers

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/release-controller/domain/releasecheck"
)

// NodeValidationResultInput is the wire shape of a single node's terminal
// outcome on validation.result:v1: the kind:"node" message, projected into the
// release read model as the node settles, and, without release_id and stage, an
// entry of the kind:"complete" message's per_node.
type NodeValidationResultInput struct {
	ReleaseID     string `json:"release_id"`
	Stage         string `json:"stage"`
	NodeID        string `json:"node_id"`
	Status        string `json:"status"`
	DBTLogURI     string `json:"dbt_log_uri,omitempty"`
	RunResultsURI string `json:"run_results_uri,omitempty"`
	// AttemptID names the node's attempt when it wrote its log to the
	// customer's bucket (releasecheck.NodeValidationResult.AttemptID).
	AttemptID string `json:"attempt_id,omitempty"`
	// DurationMS is the time the node's Job ran. It is absent for a node that
	// never started and for a skipped one.
	DurationMS int64 `json:"duration_ms,omitempty"`
	// Detail is what a failed node's Job said of the failure: the runtime's
	// result block, such as a seed check's refusal naming the column, the CSV
	// line and the value. Absent for a node that passed or was skipped.
	Detail string `json:"detail,omitempty"`
	// Warnings lists what the node's Job found that may fail a later run and
	// does not stop the release (releasecheck.Warning), for a node that passed
	// and for one that failed. Absent for a node with none.
	Warnings []string `json:"warnings,omitempty"`
}

// result is in as the release read model keeps it, for a node of the kind
// nodeType.
func (in NodeValidationResultInput) result(nodeType string) releasecheck.NodeValidationResult {
	return releasecheck.NodeValidationResult{
		NodeID:        in.NodeID,
		Status:        in.Status,
		DBTLogURI:     in.DBTLogURI,
		RunResultsURI: in.RunResultsURI,
		AttemptID:     in.AttemptID,
		DurationMS:    in.DurationMS,
		NodeType:      nodeType,
		Detail:        in.Detail,
		Warnings:      in.Warnings,
	}
}

// HandleNodeValidationResult upserts one node's outcome into the release's
// per_node_results read model so the UI can render results incrementally,
// before the kind:"complete" terminal message arrives. It loads the release
// FOR UPDATE so concurrent per-node upserts (and the terminal handler)
// serialize on the row. An unknown release is acked and dropped: a
// stale/duplicate for a pruned release has nothing to project. So is the
// message of a node whose result an ended check already holds.
func HandleNodeValidationResult(ctx context.Context, d *Deps, in NodeValidationResultInput) error {
	u := d.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer u.Rollback() //nolint:errcheck

	r, err := u.ReleaseCheckRepo().Load(ctx, in.ReleaseID)
	if err != nil {
		return fmt.Errorf("load release: %w", err)
	}
	if r == nil {
		d.Logger.Warn("per-node validation result for unknown release; dropping",
			"release_id", in.ReleaseID, "node_id", in.NodeID)
		return nil
	}

	// NodeType is stamped from the candidate topology (absent from it, e.g. a
	// non-node compile-leg failure, leaves it empty) so a reader can tell a
	// test's bind check from a model's build without a separate topology
	// lookup. The topology is read from the check's artifact through the cache.
	topo, err := candidateTopology(ctx, d, r)
	if err != nil {
		return err
	}
	var nodeType string
	for _, n := range topo {
		if n.UniqueID == in.NodeID {
			nodeType = n.NodeType
			break
		}
	}

	if !r.UpsertStageResult(in.Stage, in.result(nodeType)) {
		d.Logger.Info("per-node validation result after its check ended; dropping",
			"release_id", in.ReleaseID, "node_id", in.NodeID)
		return nil
	}
	if err := u.ReleaseCheckRepo().Save(ctx, r); err != nil {
		return fmt.Errorf("save release: %w", err)
	}
	if err := u.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}
