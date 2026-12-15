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
	"github.com/carolsimone/continuo/execution-controller/service/ports"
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
	intents ports.IntentNotifier
}

// NewSeedBuildRequestedHandler constructs the handler. schemas writes the
// schema Job that creates the release's candidate schema; intents tells every
// instance of the worker's new intent once the transaction commits.

// seedBuildJobPrefix starts the node part of a seed build's Job name, which
// keeps it apart from the Job name of the seed's check in the validation leg.
const seedBuildJobPrefix = "seed-build-"

func NewSeedBuildRequestedHandler(logger *slog.Logger, schemas CandidateSchemas, intents ports.IntentNotifier) *SeedBuildRequestedHandler {
	return &SeedBuildRequestedHandler{logger: logger, schemas: schemas, intents: intents}
}

// Handle enqueues one seed-build deployment row per seed and, when the
// request names a candidate schema, holds every row behind its gate and
// writes the first try of the schema Job that creates that schema, handed to
// the tenant's worker, all in u's transaction. msgProcID is the binding-layer
// dedup row's UUID (from message_processing); it is stored as
// message_processing_id on every enqueued row for provenance.
func (h *SeedBuildRequestedHandler) Handle(
	ctx context.Context,
	u uow.UnitOfWork,
	evt events.SeedBuildRequested,
	msgProcID uuid.UUID,
) error {
	now := time.Now()
	project, err := releasingProject(ctx, u, evt.Project, evt.ReleaseID)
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
			SourceOverlayURI: overlayOf(s, evt.SourceOverlayURI),
			DependentsCheck:  s.DependentsCheck,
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
	return createCandidateSchema(ctx, u, h.schemas, h.intents, h.logger, evt.TenantID, project, evt.ReleaseID, evt.CandidateSchema, model.ModeSeedBuild)
}

// overlayOf is the overlay of proposed source files a seed's Job lays over
// its project before `dbt seed` loads it: the fix's, for a seed the fix
// changed, so its Job loads the proposed CSV; none for any other seed, whose
// Job runs no fix's code.
func overlayOf(s events.SeedBuildNode, overlay string) string {
	if !s.ChangedByFix {
		return ""
	}
	return overlay
}
