package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/jmoiron/sqlx"
)

// PostgresUnitOfWork implements uow.UnitOfWork against a *sqlx.DB.
type PostgresUnitOfWork struct {
	db          *sqlx.DB
	tx          *sqlx.Tx
	logger      *slog.Logger
	afterCommit []func()
}

// NewPostgresUnitOfWork constructs a PostgresUnitOfWork over the given
// *sqlx.DB. The same instance can be returned from a factory closure for
// each inbound message; repos are constructed lazily per call so each
// invocation sees the current tx (or nil for autocommit).
func NewPostgresUnitOfWork(db *sqlx.DB, logger *slog.Logger) *PostgresUnitOfWork {
	return &PostgresUnitOfWork{db: db, logger: logger}
}

// OutboxTable is the outbox table this component writes its events to and its
// relay publishes from. Its insert trigger notifies the Postgres channel of the
// same name, on which the relay's waker listens.
const OutboxTable = "execution_outbox"

// DeploymentsChannel is the Postgres channel the deployments table's triggers
// notify when a deployment is accepted or Job capacity is released; the dispatcher's
// waker listens on it.
const DeploymentsChannel = "deployments"

// WorkerRemovalsChannel is the Postgres notification channel the
// worker_removals table's trigger notifies when a removal commits.
const WorkerRemovalsChannel = "worker_removals"

func (u *PostgresUnitOfWork) OutboxRepo() pkgoutbox.Repository {
	if u.tx != nil {
		return pkgoutbox.NewPostgresRepository(u.tx, OutboxTable, u.logger)
	}
	return pkgoutbox.NewPostgresRepository(u.db, OutboxTable, u.logger)
}

func (u *PostgresUnitOfWork) DeploymentsRepo() repository.DeploymentRepository {
	if u.tx != nil {
		return NewDeploymentsRepository(u.tx, u.logger)
	}
	return NewDeploymentsRepository(u.db, u.logger)
}

func (u *PostgresUnitOfWork) ValidationAggregateRepo() repository.ValidationAggregateRepository {
	if u.tx != nil {
		return NewValidationAggregateRepository(u.tx)
	}
	return NewValidationAggregateRepository(u.db)
}

func (u *PostgresUnitOfWork) CancelledRunsRepo() repository.CancelledRunsRepository {
	if u.tx != nil {
		return NewCancelledRunsRepository(u.tx)
	}
	return NewCancelledRunsRepository(u.db)
}

func (u *PostgresUnitOfWork) WorkerIntentsRepo() repository.WorkerIntentRepository {
	if u.tx != nil {
		return NewWorkerIntentRepository(u.tx)
	}
	return NewWorkerIntentRepository(u.db)
}

func (u *PostgresUnitOfWork) WorkerRefusalsRepo() repository.WorkerRefusalRepository {
	if u.tx != nil {
		return NewWorkerRefusalRepository(u.tx)
	}
	return NewWorkerRefusalRepository(u.db)
}

func (u *PostgresUnitOfWork) MaxJobSizeRepo() repository.MaxJobSizeRepository {
	if u.tx != nil {
		return NewMaxJobSizeRepository(u.tx)
	}
	return NewMaxJobSizeRepository(u.db)
}

func (u *PostgresUnitOfWork) MessageProcessingRepo() messageprocessing.Repository {
	if u.tx != nil {
		return messageprocessing.NewPostgresRepository(u.tx, u.logger)
	}
	return messageprocessing.NewPostgresRepository(u.db, u.logger)
}

func (u *PostgresUnitOfWork) Begin(ctx context.Context) error {
	if u.tx != nil {
		return fmt.Errorf("transaction already in progress")
	}
	tx, err := u.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	u.tx = tx
	u.afterCommit = nil
	return nil
}

func (u *PostgresUnitOfWork) Commit() error {
	if u.tx == nil {
		return fmt.Errorf("no transaction in progress")
	}
	err := u.tx.Commit()
	u.tx = nil
	hooks := u.afterCommit
	u.afterCommit = nil
	if err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	for _, fn := range hooks {
		fn()
	}
	return nil
}

// AfterCommit registers fn to run once the current transaction commits; a
// rollback, or a commit that fails, discards it.
func (u *PostgresUnitOfWork) AfterCommit(fn func()) {
	u.afterCommit = append(u.afterCommit, fn)
}

// Rollback rolls back the current transaction. A deferred Rollback that runs
// after a failed Commit finds the transaction already finished; sql.ErrTxDone
// is treated as a successful no-op so that case does not surface an error.
func (u *PostgresUnitOfWork) Rollback() error {
	if u.tx == nil {
		return nil
	}
	tx := u.tx
	u.tx = nil
	u.afterCommit = nil
	if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
		return err
	}
	return nil
}

var _ uow.UnitOfWork = (*PostgresUnitOfWork)(nil)
