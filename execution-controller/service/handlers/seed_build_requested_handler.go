// execution-controller/service/handlers/seed_build_requested_handler.go
package handlers

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/google/uuid"
)

// SeedBuildRequestedHandler processes seed.build.requested:v1 events by
// enqueuing one pending seed-build Deployment per seed in the request. Seeds
// are dbt roots with no intra-project upstreams, so every deployment starts
// pending (immediately dispatchable). The handler is pure orchestration — it
// never parses JSON, manages the transaction, or runs dedup (dedup is
// binding-level, keyed per-release on a deterministic outbox_entry_id).
type SeedBuildRequestedHandler struct {
	logger  *slog.Logger
	schemas CandidateSchemas
}

// seedBuildJobPrefix starts the node part of a seed build's Job name, which
// keeps it apart from the Job name of the seed's check in the validation leg.
const seedBuildJobPrefix = "seed-build-"

// NewSeedBuildRequestedHandler constructs the handler. schemas writes the
// schema Job that creates the release's candidate schema.
func NewSeedBuildRequestedHandler(logger *slog.Logger, schemas CandidateSchemas) *SeedBuildRequestedHandler {
	return &SeedBuildRequestedHandler{logger: logger, schemas: schemas}
}

// Handle enqueues one seed-build deployment row per seed and, when the
// request names a candidate schema, holds every row behind its gate and
// writes the first try of the schema Job that creates that schema, which
// waits for the dispatcher's claim, all in u's transaction. msgProcID is the binding-layer
// dedup row's UUID (from message_processing); it is stored as
// message_processing_id on every enqueued row for provenance.
func (h *SeedBuildRequestedHandler) Handle(
	ctx context.Context,
	u uow.UnitOfWork,
	evt events.SeedBuildRequested,
	msgProcID uuid.UUID,
) error {
	now := time.Now()
	project, err := releasingProject(ctx, u, evt.Project, evt.ReleaseCheck())
	if err != nil {
		return err
	}
	for _, s := range evt.Seeds {
		cmd := command.ValidationDeployTask{
			TenantID:       evt.TenantID,
			ReleaseID:      evt.ReleaseID,
			NodeID:         s.NodeID,
			ProjectName:    s.ProjectName,
			ReleaseProject: project,
			Fix:            evt.Fix,
			SchemaName:     s.SchemaName,
			TableName:      s.TableName,
			NodeType:       string(s.NodeType),
			ImageTag:       s.ImageTag,
			ImageDigest:    s.ImageDigest,
			// The seed's check in the validation leg is a Job of the same
			// release and node, named BuildValidationJobName(release, node),
			// so the seed build names its Job apart: the worker refuses a
			// Job whose name another attempt holds.
			JobName:          BuildValidationJobName(evt.ReleaseID, seedBuildJobPrefix+s.NodeID),
			CandidateSchema:  evt.CandidateSchema,
			ChangedByFix:     s.ChangedByFix,
			SourceOverlayURI: fixOverlayOf(s.ProjectName, project, evt.SourceOverlayURI),
			DependentsCheck:  s.DependentsCheck,
			Asked:            s.Asked,
			// Seed-build tasks have no SQL URI, upstreams, validation op, or prod schema.
		}
		var procID *uuid.UUID
		if msgProcID != uuid.Nil {
			id := msgProcID
			procID = &id
		}
		d := model.NewSeedBuildDeployment(cmd, procID, now)
		if evt.CandidateSchema != "" {
			if err := d.HoldForSchema(); err != nil {
				return err
			}
		}
		if err := u.DeploymentsRepo().Add(ctx, d); err != nil {
			return fmt.Errorf("add seed-build deployment %s: %w", s.NodeID, err)
		}
	}
	h.logger.Info("enqueued seed-build deployments",
		"release_id", evt.ReleaseID, "seed_count", len(evt.Seeds))
	return createCandidateSchema(ctx, u, h.schemas, evt.ReleaseCheck(), project, evt.CandidateSchema, model.ModeSeedBuild)
}

// fixOverlayOf is the overlay of proposed source files the Job of a node of
// nodeProject lays over the project before the project's dbt builds the node:
// overlay, the fix's, for every node of releasing, the project it fixes, and
// none for a node of another project. dbt loads the whole project to build one
// node, and the image holds the project without the fix, so a node the fix did
// not change needs it too. A node that names no project is one of releasing.
func fixOverlayOf(nodeProject, releasing, overlay string) string {
	if nodeProject != "" && nodeProject != releasing {
		return ""
	}
	return overlay
}
