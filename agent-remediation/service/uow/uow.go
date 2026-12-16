// Package uow declares the UnitOfWork seam; the Postgres implementation lives
// in adapters/postgres.
package uow

import (
	"context"

	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	"github.com/carolsimone/continuo/pkg/outbox"
)

// UnitOfWork groups the writes of one operation (a try's fix row, or one
// step commit of a remediation) into one transaction. Begin must be called
// before any repo method; Commit or Rollback closes the transaction.
type UnitOfWork interface {
	Begin(ctx context.Context) error
	Commit() error
	Rollback() error
	// FixRepo returns the FixRepository bound to the active transaction.
	FixRepo() repository.FixRepository
	// FailureTextRepo returns the FailureTextRepository bound to the active
	// transaction.
	FailureTextRepo() repository.FailureTextRepository
	// RemediationRepo returns the RemediationRepository bound to the active
	// transaction.
	RemediationRepo() repository.RemediationRepository
	// OutboxRepo returns the outbox.Repository bound to the active transaction.
	OutboxRepo() outbox.Repository
	// MessageProcessingRepo returns the messageprocessing.Repository bound to the
	// active transaction, used for inbound dedup of heal.triggered:v1.
	MessageProcessingRepo() messageprocessing.Repository
}
