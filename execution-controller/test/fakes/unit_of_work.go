package fakes

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
)

// FakeUnitOfWork is an in-memory UnitOfWork for handler unit tests.
// Construct it with fake repo implementations satisfying the
// pkgoutbox.Repository and messageprocessing.* interfaces.
type FakeUnitOfWork struct {
	Outbox              pkgoutbox.Repository
	Deployments         repository.DeploymentRepository
	ValidationAggregate repository.ValidationAggregateRepository
	Cancelled           repository.CancelledRunsRepository
	WorkerIntents       repository.WorkerIntentRepository
	MessageProcessing   messageprocessing.Repository

	BeginCalled    int
	CommitCalled   int
	RollbackCalled int

	inTx        bool
	afterCommit []func()
}

func (f *FakeUnitOfWork) OutboxRepo() pkgoutbox.Repository { return set("Outbox", f.Outbox) }
func (f *FakeUnitOfWork) DeploymentsRepo() repository.DeploymentRepository {
	return set("Deployments", f.Deployments)
}
func (f *FakeUnitOfWork) ValidationAggregateRepo() repository.ValidationAggregateRepository {
	return set("ValidationAggregate", f.ValidationAggregate)
}
func (f *FakeUnitOfWork) CancelledRunsRepo() repository.CancelledRunsRepository {
	return set("Cancelled", f.Cancelled)
}
func (f *FakeUnitOfWork) WorkerIntentsRepo() repository.WorkerIntentRepository {
	return set("WorkerIntents", f.WorkerIntents)
}
func (f *FakeUnitOfWork) MessageProcessingRepo() messageprocessing.Repository {
	return set("MessageProcessing", f.MessageProcessing)
}

// set returns repo, the repository the fake's field holds, and panics naming
// the field when the test left it unset: a nil repository would otherwise
// fail later with a nil pointer dereference far from its cause.
func set[R any](field string, repo R) R {
	if any(repo) == nil {
		panic("FakeUnitOfWork." + field + " is not set: the code under test asked for it, so give the test one")
	}
	return repo
}

func (f *FakeUnitOfWork) Begin(_ context.Context) error {
	if f.inTx {
		return errors.New("transaction already in progress")
	}
	f.inTx = true
	f.BeginCalled++
	return nil
}

func (f *FakeUnitOfWork) Commit() error {
	if !f.inTx {
		return errors.New("no transaction in progress")
	}
	f.inTx = false
	f.CommitCalled++
	hooks := f.afterCommit
	f.afterCommit = nil
	for _, fn := range hooks {
		fn()
	}
	return nil
}

// AfterCommit registers fn to run at the next Commit; Rollback discards it.
func (f *FakeUnitOfWork) AfterCommit(fn func()) { f.afterCommit = append(f.afterCommit, fn) }

func (f *FakeUnitOfWork) Rollback() error {
	if !f.inTx {
		return nil
	}
	f.inTx = false
	f.afterCommit = nil
	f.RollbackCalled++
	return nil
}

// Compile-time assertion.
var _ uow.UnitOfWork = (*FakeUnitOfWork)(nil)

// FakeOutboxRepository is a fake implementation of pkgoutbox.Repository for testing.
type FakeOutboxRepository struct {
	CreateFunc          func(ctx context.Context, entry *pkgoutbox.Entry) error
	GetPendingBatchFunc func(ctx context.Context, limit int) ([]*pkgoutbox.Entry, error)
	MarkProcessedFunc   func(ctx context.Context, id uuid.UUID) error
	MarkFailedFunc      func(ctx context.Context, id uuid.UUID, errorMessage string) error
	IncrementRetryFunc  func(ctx context.Context, id uuid.UUID) error

	CreateCallCount          int
	GetPendingBatchCallCount int
	MarkProcessedCallCount   int
	MarkFailedCallCount      int
	IncrementRetryCallCount  int
}

func (f *FakeOutboxRepository) Create(ctx context.Context, entry *pkgoutbox.Entry) error {
	f.CreateCallCount++
	if f.CreateFunc != nil {
		return f.CreateFunc(ctx, entry)
	}
	return nil
}

func (f *FakeOutboxRepository) GetPendingBatch(ctx context.Context, limit int) ([]*pkgoutbox.Entry, error) {
	f.GetPendingBatchCallCount++
	if f.GetPendingBatchFunc != nil {
		return f.GetPendingBatchFunc(ctx, limit)
	}
	return nil, nil
}

func (f *FakeOutboxRepository) MarkProcessed(ctx context.Context, id uuid.UUID) error {
	f.MarkProcessedCallCount++
	if f.MarkProcessedFunc != nil {
		return f.MarkProcessedFunc(ctx, id)
	}
	return nil
}

func (f *FakeOutboxRepository) MarkProcessedBatch(ctx context.Context, ids []uuid.UUID) error {
	for _, id := range ids {
		if err := f.MarkProcessed(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (f *FakeOutboxRepository) MarkFailed(ctx context.Context, id uuid.UUID, errorMessage string) error {
	f.MarkFailedCallCount++
	if f.MarkFailedFunc != nil {
		return f.MarkFailedFunc(ctx, id, errorMessage)
	}
	return nil
}

func (f *FakeOutboxRepository) IncrementRetry(ctx context.Context, id uuid.UUID) error {
	f.IncrementRetryCallCount++
	if f.IncrementRetryFunc != nil {
		return f.IncrementRetryFunc(ctx, id)
	}
	return nil
}

// FakeMessageProcessingRepository is a fake implementation of messageprocessing.Repository for testing.
// InsertIfNotExists tracks seen (messageID, streamName) pairs: the first call inserts (returns true),
// subsequent calls with the same pair are duplicates (returns false).
type FakeMessageProcessingRepository struct {
	InsertIfNotExistsFunc       func(ctx context.Context, msgProc *messageprocessing.MessageProcessing) (uuid.UUID, bool, error)
	GetByMessageIDAndStreamFunc func(ctx context.Context, messageID, streamName string) (*messageprocessing.MessageProcessing, error)
	GetByIDFunc                 func(ctx context.Context, id uuid.UUID) (*messageprocessing.MessageProcessing, error)
	UpdateStateFunc             func(ctx context.Context, id uuid.UUID, state string) error

	InsertIfNotExistsCallCount int
	seen                       map[string]uuid.UUID // key: "messageID\x00streamName"
}

// GetByID returns a synthetic "completed" row by default. Override GetByIDFunc
// in tests that need fine control over the returned state.
func (f *FakeMessageProcessingRepository) GetByID(ctx context.Context, id uuid.UUID) (*messageprocessing.MessageProcessing, error) {
	if f.GetByIDFunc != nil {
		return f.GetByIDFunc(ctx, id)
	}
	return &messageprocessing.MessageProcessing{ID: id, State: "completed"}, nil
}

func (f *FakeMessageProcessingRepository) InsertIfNotExists(ctx context.Context, msgProc *messageprocessing.MessageProcessing) (uuid.UUID, bool, error) {
	f.InsertIfNotExistsCallCount++
	if f.InsertIfNotExistsFunc != nil {
		return f.InsertIfNotExistsFunc(ctx, msgProc)
	}
	if f.seen == nil {
		f.seen = make(map[string]uuid.UUID)
	}
	key := msgProc.MessageID + "\x00" + msgProc.StreamName
	if id, exists := f.seen[key]; exists {
		return id, false, nil // already seen → duplicate
	}
	id := uuid.New()
	f.seen[key] = id
	return id, true, nil // newly inserted
}

func (f *FakeMessageProcessingRepository) AlreadyProcessed(_ context.Context, _, _ string, _ *uuid.UUID) (bool, error) {
	return false, nil
}

func (f *FakeMessageProcessingRepository) GetByMessageIDAndStream(ctx context.Context, messageID, streamName string) (*messageprocessing.MessageProcessing, error) {
	if f.GetByMessageIDAndStreamFunc != nil {
		return f.GetByMessageIDAndStreamFunc(ctx, messageID, streamName)
	}
	if f.seen != nil {
		key := messageID + "\x00" + streamName
		if id, exists := f.seen[key]; exists {
			return &messageprocessing.MessageProcessing{
				ID:         id,
				MessageID:  messageID,
				StreamName: streamName,
				State:      "completed",
			}, nil
		}
	}
	return &messageprocessing.MessageProcessing{
		ID:         uuid.New(),
		MessageID:  messageID,
		StreamName: streamName,
		State:      "completed",
	}, nil
}

func (f *FakeMessageProcessingRepository) UpdateState(ctx context.Context, id uuid.UUID, state string) error {
	if f.UpdateStateFunc != nil {
		return f.UpdateStateFunc(ctx, id, state)
	}
	return nil
}

func (f *FakeMessageProcessingRepository) DeleteOlderThan(_ context.Context, _ time.Duration, _ int) (int64, error) {
	return 0, nil
}
