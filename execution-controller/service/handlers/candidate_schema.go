package handlers

import (
	"context"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	workerintents "github.com/carolsimone/continuo/execution-controller/service/intents"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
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

// SchemaTeardownHandler tears a release check down once the check no longer
// needs its candidate schema: it deletes the check's seed check files, which
// hold seed rows and live only while the check runs, and writes the first try
// of the schema Job that drops the candidate schema, handed to the worker, in
// the caller's transaction, so nothing waits for the drop. A failed drop is
// tried again later (workerjobs); a failed delete is returned, so the
// teardown message is delivered again.
type SchemaTeardownHandler struct {
	logger     *slog.Logger
	schemas    CandidateSchemas
	intents    ports.IntentNotifier
	seedChecks ports.SeedCheckFiles
}

// NewSchemaTeardownHandler constructs the handler.
func NewSchemaTeardownHandler(logger *slog.Logger, schemas CandidateSchemas, intents ports.IntentNotifier,
	seedChecks ports.SeedCheckFiles) *SchemaTeardownHandler {
	return &SchemaTeardownHandler{logger: logger, schemas: schemas, intents: intents, seedChecks: seedChecks}
}

// Handle deletes the seed check files of releaseID, then writes the drop of
// schema, the candidate schema of releaseID, in u's
// transaction, and tells every instance of the worker's new intent once it
// commits.
func (h *SchemaTeardownHandler) Handle(ctx context.Context, u uow.UnitOfWork, releaseID, schema string) error {
	if err := h.seedChecks.DeleteRelease(ctx, releaseID); err != nil {
		return err
	}
	handed, err := h.schemas.DropSchema(ctx, u, releaseID, schema)
	if err != nil {
		return err
	}
	notifyAfterCommit(u, h.intents, h.logger, handed)
	return nil
}
