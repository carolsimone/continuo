package handlers

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/seeds"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// recordsBuiltVersions reports whether a succeeded task of r loaded its node's
// version of r's release into the warehouse: run-controller chose r's tasks from that
// release, and r's operation writes the table. A test only reads it.
func recordsBuiltVersions(r *run.Run) bool {
	return r.PlannedAt() != nil && r.ReleaseID() != "" && r.Operation() != model.OperationTest
}

// recordLoadedVersion records the version task, a succeeded task of a run
// that names a release, loaded into the warehouse: its node's content hash and
// seed column fingerprint in that release, the image the task ran, and the run
// and task. It returns what the release states of the node. A task whose node
// the release lacks or holds without a content hash records nothing.
func recordLoadedVersion(ctx context.Context, u uow.UnitOfWork, tenantID string, logger *slog.Logger, r *run.Run, task run.Task) (topology.LoadedNode, error) {
	key := topology.KeyOf(task.SchemaName, task.TableName)
	node, found, err := u.Topology().LoadedNode(ctx, tenantID, r.ReleaseID(), key)
	if err != nil {
		return topology.LoadedNode{}, fmt.Errorf("read %s in release %s: %w", key, r.ReleaseID(), err)
	}
	if !found || node.ContentHash == "" {
		logger.Info("task status: node has no content hash in the run's release; no loaded version recorded",
			"task_id", task.TaskID, "node_key", key, "release_id", r.ReleaseID(), "in_release", found)
		return node, nil
	}
	if err := u.Materializations().RecordBuilt(ctx, tenantID, seeds.Built{
		Key:             key,
		ContentHash:     node.ContentHash,
		SeedColumnsHash: node.SeedColumnsHash,
		ImageTag:        task.ImageTag,
		ReleaseID:       r.ReleaseID(),
		RunID:           r.RunID(),
		TaskID:          task.TaskID,
		At:              u.Clock().Now(),
		Source:          seeds.SourceBuild,
	}); err != nil {
		return topology.LoadedNode{}, fmt.Errorf("record the loaded version of %s: %w", key, err)
	}
	logger.Info("task status: loaded version recorded",
		"task_id", task.TaskID, "node_key", key, "release_id", r.ReleaseID(), "content_hash", node.ContentHash)
	return node, nil
}
