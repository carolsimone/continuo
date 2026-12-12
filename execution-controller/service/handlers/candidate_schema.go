package handlers

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

// CandidateSchemas writes, in u's transaction, the schema Jobs that create
// and drop a release check's candidate schema (workerjobs.Service). Each returns the worker to
// notify once the transaction commits, nil when nothing was handed over.
type CandidateSchemas interface {
	CreateSchema(ctx context.Context, u uow.UnitOfWork, tenantID, project, releaseID, schema string, gates model.Mode) (*workerconn.Identity, error)
	DropSchema(ctx context.Context, u uow.UnitOfWork, releaseID, schema string) (*workerconn.Identity, error)
}

// createCandidateSchema writes, in u's transaction, the first try of the
// schema Job that creates schema for the gates leg of releaseID, run with the
// login of project, the releasing project, and tells
// every instance of the worker's new intent once the transaction commits. A
// request that names no candidate schema writes none: its rows are not held.
func createCandidateSchema(ctx context.Context, u uow.UnitOfWork, schemas CandidateSchemas, intents ports.IntentNotifier,
	logger *slog.Logger, tenantID, project, releaseID, schema string, gates model.Mode) error {
	if schema == "" {
		return nil
	}
	handed, err := schemas.CreateSchema(ctx, u, tenantID, project, releaseID, schema, gates)
	if err != nil {
		return err
	}
	notifyAfterCommit(u, intents, logger, handed)
	return nil
}

// notifyAfterCommit tells every instance that handed has a new intent once
// u commits; nothing happens when handed is nil.
func notifyAfterCommit(u uow.UnitOfWork, intents ports.IntentNotifier, logger *slog.Logger, handed *workerconn.Identity) {
	if handed == nil {
		return
	}
	id := *handed
	u.AfterCommit(func() { workerintents.Notify(intents, logger, id, workerconn.IntentKindRun) })
}

// SchemaTeardownHandler drops a release check's candidate schema once the
// check no longer needs it: it writes the first try of the schema Job that
// drops it, handed to the worker, in the caller's transaction, so nothing
// waits for the drop. A failed drop is tried again later (workerjobs).
type SchemaTeardownHandler struct {
	logger  *slog.Logger
	schemas CandidateSchemas
	intents ports.IntentNotifier
}

// NewSchemaTeardownHandler constructs the handler.
func NewSchemaTeardownHandler(logger *slog.Logger, schemas CandidateSchemas, intents ports.IntentNotifier) *SchemaTeardownHandler {
	return &SchemaTeardownHandler{logger: logger, schemas: schemas, intents: intents}
}

// Handle writes the drop of schema, the candidate schema of releaseID, in u's
// transaction, and tells every instance of the worker's new intent once it
// commits.
func (h *SchemaTeardownHandler) Handle(ctx context.Context, u uow.UnitOfWork, releaseID, schema string) error {
	handed, err := h.schemas.DropSchema(ctx, u, releaseID, schema)
	if err != nil {
		return err
	}
	notifyAfterCommit(u, h.intents, h.logger, handed)
	return nil
}

// releasingProject is the project a leg request names, whose roles every Job
// of the leg runs with, or, for a request that names none (one an earlier
// release-controller wrote), the project of the release's newest compile,
// the project it released. A request with neither, such as a Python
// release's, is refused for good: no Job of its leg could name a login.
func releasingProject(ctx context.Context, u uow.UnitOfWork, named, releaseID string) (string, error) {
	if named != "" {
		return named, nil
	}
	project, found, err := u.DeploymentsRepo().CompiledProject(ctx, releaseID)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("release check %s: the request names no releasing project, and no compile of it names one: %w",
			releaseID, pkgevents.ErrPermanent)
	}
	return project, nil
}
