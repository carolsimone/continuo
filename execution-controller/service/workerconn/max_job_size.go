package workerconn

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/event"
	domain "github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
)

// MaxJobSizes takes the maximum Job size each worker tells, the most memory and
// CPU an admin lets a team ask for one of its nodes, and publishes it for
// release-controller (worker.max_job_size.told:v1).
type MaxJobSizes struct {
	newUoW   func() uow.UnitOfWork
	instance string
}

// NewMaxJobSizes returns the MaxJobSizes of the execution-controller instance
// named instance.
func NewMaxJobSizes(newUoW func() uow.UnitOfWork, instance string) *MaxJobSizes {
	return &MaxJobSizes{newUoW: newUoW, instance: instance}
}

// Told stores most as what the worker of the lease l told, and publishes it
// under the worker's tenant, in one transaction. Every tell is published, one
// that changes nothing too, so a reader that lost its copy has it again when the
// worker next connects. A connection whose lease a newer one took changes
// nothing.
func (m *MaxJobSizes) Told(ctx context.Context, l domain.Lease, most model.MaxJobSizes) error {
	u := m.newUoW()
	if err := u.Begin(ctx); err != nil {
		return err
	}
	defer func() { _ = u.Rollback() }()
	toldAt, held, err := u.MaxJobSizeRepo().Store(ctx, m.instance, l, most)
	if err != nil || !held {
		return err
	}
	payload, err := json.Marshal(pkgevents.MaxJobSizeTold{ToldAt: toldAt, MaxJobSizes: most})
	if err != nil {
		return fmt.Errorf("render the maximum Job size of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	stored, err := outbox.WrapTenant(l.TenantID, payload)
	if err != nil {
		return fmt.Errorf("store the maximum Job size of worker %s/%s under its tenant: %w", l.TenantID, l.WorkerID, err)
	}
	// A worker is named by its tenant and its id, not by a UUID, so each row
	// gets an aggregate id of its own.
	if err := u.OutboxRepo().Create(ctx, &outbox.Entry{AggregateType: "worker", AggregateID: uuid.New(),
		EventType: event.EventTypeMaxJobSizeTold, Payload: stored, StreamName: streams.WorkerMaxJobSizeToldV1}); err != nil {
		return fmt.Errorf("publish the maximum Job size of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return u.Commit()
}
