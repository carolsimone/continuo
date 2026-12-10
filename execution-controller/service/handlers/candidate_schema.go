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
	CreateSchema(ctx context.Context, u uow.UnitOfWork, tenantID, releaseID, schema string, gates model.Mode) (*workerconn.Identity, error)
	DropSchema(ctx context.Context, u uow.UnitOfWork, tenantID, releaseID, schema string) (*workerconn.Identity, error)
}

// createCandidateSchema writes, in u's transaction, the first try of the
// schema Job that creates schema for the gates leg of releaseID, and tells
// every instance of the worker's new intent once the transaction commits. A
// request that names no candidate schema writes none: its rows are not held.
func createCandidateSchema(ctx context.Context, u uow.UnitOfWork, schemas CandidateSchemas, intents ports.IntentNotifier,
	logger *slog.Logger, tenantID, releaseID, schema string, gates model.Mode) error {
	if schema == "" {
		return nil
	}
	handed, err := schemas.CreateSchema(ctx, u, tenantID, releaseID, schema, gates)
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
