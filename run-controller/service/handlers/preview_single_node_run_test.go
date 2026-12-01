package handlers_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/identity"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/runplan"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/carolsimone/continuo/run-controller/service/handlers"
	"github.com/carolsimone/continuo/run-controller/service/runstart"
	"github.com/carolsimone/continuo/run-controller/service/uow"
)

// previewTopology is the live rel-5, which holds the model analytics.orders
// of project svc.
type previewTopology struct {
	uow.LiveReleaseOnly
}

func (previewTopology) Graph(_ context.Context, _, _ string, keys []topology.NodeKey) (topology.Graph, error) {
	orders := topology.Node{
		Key: "analytics.orders", ProjectName: "svc", SchemaName: "analytics", TableName: "orders",
		NodeType: string(model.NodeTypeDbtModel), Materialized: "table", ScheduleName: "daily",
	}
	return topology.NewGraph([]topology.Node{orders}, nil).Restrict(keys), nil
}

// previewRuns holds one source run and fails a test that saves a run.
type previewRuns struct {
	repository.RunRepository
	t      *testing.T
	source *run.Run
}

func (r *previewRuns) GetRun(context.Context, string, uuid.UUID) (*run.Run, error) {
	return r.source, nil
}
func (r *previewRuns) SaveRun(context.Context, *run.Run) error {
	r.t.Error("a preview saved a run")
	return nil
}

func newPreviewer(t *testing.T, source *run.Run) (*handlers.SingleNodeRunPreviewer, *uow.FakeUnitOfWork) {
	t.Helper()
	u := &uow.FakeUnitOfWork{TopologyRepo: &previewTopology{
		LiveReleaseOnly: uow.LiveReleaseOnly{Live: topology.Pointer{ReleaseID: "rel-5", PromotionSeq: 5}},
	}}
	u.SetRunRepo(&previewRuns{t: t, source: source})
	planner := runstart.Planner{Tasks: run.TaskDefaults{MaxRetries: 2, Timeout: time.Hour}}
	return handlers.NewSingleNodeRunPreviewer(planner, func() uow.UnitOfWork { return u }, slog.Default()), u
}

func ordersInput(op model.Operation) handlers.StartSingleNodeRunInput {
	return handlers.StartSingleNodeRunInput{
		TenantID:       pkgevents.DefaultTenantID,
		Target:         run.NodeID{ProjectName: "svc", SchemaName: "analytics", TableName: "orders"},
		MetadataSource: run.MetadataSourceLatest, Operation: op,
	}
}

// A preview makes the selection a single-node run of the same input makes on
// the live release, in a transaction it rolls back, so it writes nothing: a
// model's full refresh is the model's one task.
func TestSingleNodeRunPreviewer_SelectsTheRunAndWritesNothing(t *testing.T) {
	p, u := newPreviewer(t, nil)

	sel, err := p.Preview(context.Background(), ordersInput(model.OperationFullRefresh))

	require.NoError(t, err)
	assert.Equal(t, run.ReleaseStamp{ReleaseID: "rel-5", PromotionSeq: 5}, sel.Stamp)
	require.Len(t, sel.Plan.Tasks, 1)
	assert.Equal(t, topology.NodeKey("analytics.orders"), sel.Plan.Tasks[0].Key)
	assert.Equal(t, []topology.NodeKey{"analytics.orders"}, sel.Plan.Ready)
	assert.Equal(t, 1, u.BeginCalled)
	assert.Equal(t, 1, u.RollbackCalled)
	assert.Zero(t, u.CommitCalled)
}

// A request the start would refuse is the same refusal, and the transaction
// is rolled back: a node the release does not hold, acknowledged objects on a
// model, and a source run that has not ended.
func TestSingleNodeRunPreviewer_ReturnsTheRefusalOfTheStart(t *testing.T) {
	t.Run("a node the release does not hold", func(t *testing.T) {
		p, u := newPreviewer(t, nil)
		in := ordersInput(model.OperationRun)
		in.Target.TableName = "ghost"

		_, err := p.Preview(context.Background(), in)

		require.ErrorIs(t, err, runplan.ErrTargetNotFound)
		assert.Equal(t, 1, u.RollbackCalled)
		assert.Zero(t, u.CommitCalled)
	})
	t.Run("an acknowledgement on a model", func(t *testing.T) {
		p, _ := newPreviewer(t, nil)
		in := ordersInput(model.OperationFullRefresh)
		in.AcknowledgedDependents = []string{"bi.report"}

		_, err := p.Preview(context.Background(), in)

		require.ErrorIs(t, err, runplan.ErrAcknowledgementNotAllowed)
	})
	t.Run("a source run that has not ended", func(t *testing.T) {
		created := time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)
		running := run.HydrateRun(pkgevents.DefaultTenantID, uuid.New(), "daily", run.RunStatusRunning, run.KindCron, nil,
			identity.SystemUserID, model.OperationRun, created, nil, nil, nil, nil, nil, nil, nil, 0)
		p, u := newPreviewer(t, running)
		in := ordersInput(model.OperationFullRefresh)
		in.MetadataSource = run.MetadataSourceReleaseOfRun
		id := running.RunID()
		in.SourceRunID = &id

		_, err := p.Preview(context.Background(), in)

		require.ErrorIs(t, err, handlers.ErrSourceRunNotTerminal)
		assert.Equal(t, 1, u.RollbackCalled)
	})
}
