package handlers

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
)

// CandidateSchemas writes, in u's transaction, the first try of the schema
// Job that creates or drops a release check's candidate schema
// (workerjobs.Service), which waits for the dispatcher's claim like any
// attempt.
type CandidateSchemas interface {
	CreateSchema(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, project, schema string, gates model.Mode) error
	DropSchema(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, schema string) error
}

// createCandidateSchema writes, in u's transaction, the first try of the
// schema Job that creates schema for the gates leg of the release check check,
// run with the login of project, the releasing project. A request that names
// no candidate schema writes none: its rows are not held.
func createCandidateSchema(ctx context.Context, u uow.UnitOfWork, schemas CandidateSchemas,
	check model.ReleaseCheckKey, project, schema string, gates model.Mode) error {
	if schema == "" {
		return nil
	}
	return schemas.CreateSchema(ctx, u, check, project, schema, gates)
}

// SchemaTeardownHandler tears a release check down once the check no longer
// needs its candidate schema: it deletes the check's seed check files, which
// hold seed rows and live only while the check runs, and writes the first try
// of the schema Job that drops the candidate schema, which waits for the
// dispatcher's claim, in the caller's transaction, so nothing waits for the
// drop. A failed drop is tried again later (workerjobs); a failed delete is
// returned, so the teardown message is delivered again.
type SchemaTeardownHandler struct {
	schemas    CandidateSchemas
	seedChecks ports.SeedCheckFiles
}

// NewSchemaTeardownHandler constructs the handler.
func NewSchemaTeardownHandler(schemas CandidateSchemas, seedChecks ports.SeedCheckFiles) *SchemaTeardownHandler {
	return &SchemaTeardownHandler{schemas: schemas, seedChecks: seedChecks}
}

// Handle deletes the seed check files of the release check check, then
// writes the drop of schema, its candidate schema, in u's transaction.
func (h *SchemaTeardownHandler) Handle(ctx context.Context, u uow.UnitOfWork, check model.ReleaseCheckKey, schema string) error {
	if err := h.seedChecks.DeleteRelease(ctx, check.ReleaseID); err != nil {
		return err
	}
	return h.schemas.DropSchema(ctx, u, check, schema)
}
