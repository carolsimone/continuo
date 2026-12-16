package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jmoiron/sqlx"

	"github.com/carolsimone/continuo/agent-remediation/domain/repository"
	"github.com/carolsimone/continuo/agent-remediation/service/uow"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	"github.com/carolsimone/continuo/pkg/outbox"
)

// UnitOfWork manages a single Postgres transaction and the repositories scoped
// to it.
type UnitOfWork struct {
	db               *sqlx.DB
	tx               *sqlx.Tx
	logger           *slog.Logger
	projectRepoPaths map[string]string
}

var _ uow.UnitOfWork = (*UnitOfWork)(nil)

// NewUnitOfWork constructs a Postgres-backed UnitOfWork. projectRepoPaths is
// forwarded to the transaction-scoped FixRepository so a per-project PR
// claim can split a fix's edits by owning project.
func NewUnitOfWork(db *sqlx.DB, logger *slog.Logger, projectRepoPaths map[string]string) *UnitOfWork {
	return &UnitOfWork{db: db, logger: logger, projectRepoPaths: projectRepoPaths}
}

func (u *UnitOfWork) Begin(ctx context.Context) error {
	tx, err := u.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	u.tx = tx
	return nil
}

func (u *UnitOfWork) Commit() error {
	if u.tx == nil {
		return nil
	}
	err := u.tx.Commit()
	u.tx = nil
	return err
}

func (u *UnitOfWork) Rollback() error {
	if u.tx == nil {
		return nil
	}
	err := u.tx.Rollback()
	u.tx = nil
	return err
}

// FixRepo returns the FixRepository bound to the current transaction.
func (u *UnitOfWork) FixRepo() repository.FixRepository {
	return NewFixRepository(u.tx, u.projectRepoPaths)
}

// FailureTextRepo returns the FailureTextRepository bound to the current
// transaction.
func (u *UnitOfWork) FailureTextRepo() repository.FailureTextRepository {
	return NewFailureTextRepository(u.tx)
}

// RemediationRepo returns the RemediationRepository bound to the current
// transaction.
func (u *UnitOfWork) RemediationRepo() repository.RemediationRepository {
	return NewRemediationRepository(u.tx)
}

// OutboxTable is the outbox table this component writes its events to and its
// relay publishes from. Its insert trigger notifies the Postgres channel of the
// same name, on which the relay's waker listens.
const OutboxTable = "agent_remediation_outbox"

// OutboxRepo returns the pkg/outbox repository bound to agent_remediation_outbox
// on the current transaction.
func (u *UnitOfWork) OutboxRepo() outbox.Repository {
	return outbox.NewPostgresRepository(u.tx, OutboxTable, u.logger)
}

// MessageProcessingRepo returns the messageprocessing.Repository bound to the
// current transaction, used for inbound dedup of heal.triggered:v1.
func (u *UnitOfWork) MessageProcessingRepo() messageprocessing.Repository {
	return messageprocessing.NewPostgresRepository(u.tx, u.logger)
}
