package fakes

import (
	"context"
	"errors"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgoutbox "github.com/carolsimone/continuo/pkg/outbox"
)

// FakeUnitOfWork is an in-memory UnitOfWork for handler unit tests.
// Construct it with fake repo implementations satisfying the
// pkgoutbox.Repository and messageprocessing.* interfaces. Its transaction
// rules are PostgresUnitOfWork's: uowtest.RunTransactionContract holds both
// to them.
type FakeUnitOfWork struct {
	Outbox              pkgoutbox.Repository
	Deployments         repository.DeploymentRepository
	ValidationAggregate repository.ValidationAggregateRepository
	Cancelled           repository.CancelledRunsRepository
	WorkerIntents       repository.WorkerIntentRepository
	WorkerRefusals      repository.WorkerRefusalRepository
	MaxJobSizes         repository.MaxJobSizeRepository
	MessageProcessing   messageprocessing.Repository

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
func (f *FakeUnitOfWork) WorkerRefusalsRepo() repository.WorkerRefusalRepository {
	return set("WorkerRefusals", f.WorkerRefusals)
}
func (f *FakeUnitOfWork) MaxJobSizeRepo() repository.MaxJobSizeRepository {
	return set("MaxJobSizes", f.MaxJobSizes)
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
	f.afterCommit = nil
	return nil
}

func (f *FakeUnitOfWork) Commit() error {
	if !f.inTx {
		return errors.New("no transaction in progress")
	}
	f.inTx = false
	hooks := f.afterCommit
	f.afterCommit = nil
	for _, fn := range hooks {
		fn()
	}
	return nil
}

// AfterCommit registers fn to run at the next Commit; Begin and Rollback
// discard it.
func (f *FakeUnitOfWork) AfterCommit(fn func()) { f.afterCommit = append(f.afterCommit, fn) }

func (f *FakeUnitOfWork) Rollback() error {
	if !f.inTx {
		return nil
	}
	f.inTx = false
	f.afterCommit = nil
	return nil
}

// Compile-time assertion.
var _ uow.UnitOfWork = (*FakeUnitOfWork)(nil)
