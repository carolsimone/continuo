package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	messageprocessing "github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
	"github.com/carolsimone/continuo/release-controller/service/ports"
	"github.com/carolsimone/continuo/release-controller/service/uow"
	"github.com/jmoiron/sqlx"
)

// UnitOfWork manages a single Postgres transaction and exposes all
// transaction-scoped repositories handlers need. Callers own its lifecycle:
// Begin → (work) → Commit, with Rollback on any failure.
type UnitOfWork struct {
	db      *sqlx.DB
	tx      *sqlx.Tx
	inTx    bool
	logger  *slog.Logger
	deleter ports.CandidateSQLDeleter
}

// NewUnitOfWork creates a new Postgres-backed UnitOfWork. deleter is used by
// ReleaseCheckRepo to remove candidate-SQL objects from S3 when checks are pruned.
func NewUnitOfWork(db *sqlx.DB, logger *slog.Logger, deleter ports.CandidateSQLDeleter) *UnitOfWork {
	return &UnitOfWork{db: db, logger: logger, deleter: deleter}
}

var _ uow.UnitOfWork = (*UnitOfWork)(nil)

// queryer returns the active transaction when one is open, or the connection
// pool otherwise. This allows repositories to work identically in both modes.
func (u *UnitOfWork) queryer() Queryer {
	if u.tx != nil {
		return u.tx
	}
	return u.db
}

// ReleaseCheckRepo returns the check repository bound to the current queryer.
func (u *UnitOfWork) ReleaseCheckRepo() repository.ReleaseCheckRepository {
	return NewReleaseCheckRepository(u.queryer(), u.deleter)
}

// LiveReleaseRepo returns the live-release repository bound to the current queryer.
func (u *UnitOfWork) LiveReleaseRepo() repository.LiveReleaseRepository {
	return NewLiveReleaseRepository(u.queryer())
}

// ProductionPointerRepo returns the per-project production pointer repository bound
// to the current queryer.
func (u *UnitOfWork) ProductionPointerRepo() repository.ProductionPointerRepository {
	return NewProductionPointerRepository(u.queryer())
}

// PromotionSequenceRepo returns the promotion-sequence repository bound to the
// current queryer.
func (u *UnitOfWork) PromotionSequenceRepo() repository.PromotionSequenceRepository {
	return NewPromotionSequenceRepository(u.queryer())
}

// MaxJobSizeRepo returns the repository of each tenant's maximum Job size,
// bound to the current queryer.
func (u *UnitOfWork) MaxJobSizeRepo() repository.MaxJobSizeRepository {
	return NewMaxJobSizeRepository(u.queryer())
}

// OutboxTable is the outbox table this component writes its events to and its
// relay publishes from. Its insert trigger notifies the Postgres channel of the
// same name, on which the relay's waker listens.
const OutboxTable = "release_controller_outbox"

// OutboxRepo returns the outbox repository for the release_controller_outbox
// table. When a transaction is active the repository operates inside it, so
// outbox writes are atomic with the rest of the handler's changes.
func (u *UnitOfWork) OutboxRepo() pkgoutbox.Repository {
	if u.tx != nil {
		return pkgoutbox.NewPostgresRepository(u.tx, OutboxTable, u.logger)
	}
	return pkgoutbox.NewPostgresRepository(u.db, OutboxTable, u.logger)
}

// MessageProcessingRepo returns the message-processing repository. When a
// transaction is active the repository operates inside it.
func (u *UnitOfWork) MessageProcessingRepo() messageprocessing.Repository {
	if u.tx != nil {
		return messageprocessing.NewPostgresRepository(u.tx, u.logger)
	}
	return messageprocessing.NewPostgresRepository(u.db, u.logger)
}

// Begin starts a new database transaction.
func (u *UnitOfWork) Begin(ctx context.Context) error {
	if u.inTx {
		return fmt.Errorf("transaction already in progress")
	}
	tx, err := u.db.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	u.tx = tx
	u.inTx = true
	return nil
}

// Commit commits the current transaction.
func (u *UnitOfWork) Commit() error {
	if !u.inTx || u.tx == nil {
		return fmt.Errorf("no tx in progress")
	}
	err := u.tx.Commit()
	u.tx = nil
	u.inTx = false
	if err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// Rollback rolls back the current transaction. Calling Rollback when no
// transaction is in progress is a no-op. A deferred Rollback that runs after a
// failed Commit finds the transaction already finished; sql.ErrTxDone is
// treated as a successful no-op so that case does not surface an error.
func (u *UnitOfWork) Rollback() error {
	if !u.inTx || u.tx == nil {
		return nil
	}
	err := u.tx.Rollback()
	u.tx = nil
	u.inTx = false
	if err != nil && !errors.Is(err, sql.ErrTxDone) {
		return fmt.Errorf("rollback: %w", err)
	}
	return nil
}

// releaseQueueAdvisoryLockKey is the integer key passed to
// pg_advisory_xact_lock to serialise AdvanceQueue invocations across all
// release-controller callers. The value is arbitrary; only stability matters.
// Generated once for this component; do not change.
const releaseQueueAdvisoryLockKey int64 = 7142026052800

// LockReleaseQueue acquires a tx-scoped advisory lock on the release queue.
// Concurrent transactions calling this method block until the holder commits
// or rolls back, providing serial access to the queue-advance critical
// section. Must be called inside an active transaction.
func (u *UnitOfWork) LockReleaseQueue(ctx context.Context) error {
	if !u.inTx || u.tx == nil {
		return fmt.Errorf("LockReleaseQueue: no tx in progress")
	}
	if _, err := u.tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", releaseQueueAdvisoryLockKey); err != nil {
		return fmt.Errorf("acquire release-queue advisory lock: %w", err)
	}
	return nil
}
