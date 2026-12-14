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

// TableCheckRequestedHandler processes table.check.requested:v1 events by
// enqueuing one pending table check deployment per project of the request,
// named by the project. Its Job asks, with the project's own login, which of
// the project's tables the request names production holds; it builds
// nothing, so no row waits for a candidate schema. Dedup is binding-level,
// keyed per release.
type TableCheckRequestedHandler struct {
	logger *slog.Logger
}

// NewTableCheckRequestedHandler constructs the handler.
func NewTableCheckRequestedHandler(logger *slog.Logger) *TableCheckRequestedHandler {
	return &TableCheckRequestedHandler{logger: logger}
}

// Handle enqueues the table check deployments in u's transaction. msgProcID
// is the binding-layer dedup row's UUID, stored as message_processing_id on
// every row for provenance.
func (h *TableCheckRequestedHandler) Handle(ctx context.Context, u uow.UnitOfWork, evt events.TableCheckRequested, msgProcID uuid.UUID) error {
	now := time.Now()
	var procID *uuid.UUID
	if msgProcID != uuid.Nil {
		id := msgProcID
		procID = &id
	}
	for _, p := range evt.Projects {
		cmd := command.ValidationDeployTask{
			TenantID:       evt.TenantID,
			ReleaseID:      evt.ReleaseID,
			NodeID:         p.Project,
			ProjectName:    p.Project,
			ReleaseProject: evt.Project,
			Fix:            evt.Fix,
			Tables:         p.Tables,
			// The compile Job of the releasing project is named by the
			// project too, so the table check's name says what it is.
			JobName: BuildValidationJobName(evt.ReleaseID, "table-check-"+p.Project),
		}
		if err := u.DeploymentsRepo().Add(ctx, model.NewTableCheckDeployment(cmd, procID, now)); err != nil {
			return fmt.Errorf("add table check deployment for project %s: %w", p.Project, err)
		}
	}
	h.logger.Info("enqueued table check deployments", "release_id", evt.ReleaseID, "project_count", len(evt.Projects))
	return nil
}
