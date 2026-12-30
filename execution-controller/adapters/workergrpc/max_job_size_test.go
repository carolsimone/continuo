//go:build integration

package workergrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/workerconn"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The maximum Job size a worker names in Hello, and each one it sends later,
// is stored on the worker's row and written to the outbox; a Hello that names
// none stores none.
func TestAWorkerTellsItsMaximumJobSizeInHelloAndWhenItChanges(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	sizes := workerconn.NewMaxJobSizes(func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger) }, "ec-test")
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0", nil, []workergrpc.Option{workergrpc.WithMaxJobSizes(sizes)})
	stored := func(worker string) (sizes *string, events int) {
		require.NoError(t, db.Get(&sizes, `SELECT max_job_sizes::text FROM worker_connections WHERE worker_id = $1`, worker))
		require.NoError(t, db.Get(&events, `SELECT count(*) FROM execution_outbox WHERE stream_name = $1`, streams.WorkerMaxJobSizeToldV1))
		return sizes, events
	}
	connect := func(worker string, most *workerv1.MaxJobSizes) workerv1.WorkerConnection_AttemptsClient {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		stream, err := h.dial(t, h.register(t, worker)).Attempts(ctx)
		require.NoError(t, err)
		msg := hello(worker, 1)
		msg.GetHello().MaxJobSizes = most
		require.NoError(t, stream.Send(msg))
		welcome, err := stream.Recv()
		require.NoError(t, err)
		require.NotNil(t, welcome.GetWelcome().GetAccepted())
		return stream
	}
	becomes := func(want string, wantEvents int) {
		t.Helper()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			got, events := stored("worker")
			if assert.NotNil(c, got) {
				assert.JSONEq(c, want, *got)
			}
			assert.Equal(c, wantEvents, events)
		}, 5*time.Second, 20*time.Millisecond)
	}

	stream := connect("worker", &workerv1.MaxJobSizes{Default: &workerv1.JobAmounts{MemoryBytes: 8 << 30, CpuMillicores: 4000}})
	becomes(`{"default": {"memory_bytes": 8589934592, "cpu_millicores": 4000}}`, 1)

	require.NoError(t, stream.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_MaxJobSizes{MaxJobSizes: &workerv1.MaxJobSizes{
		Default:  &workerv1.JobAmounts{MemoryBytes: 8 << 30, CpuMillicores: 4000},
		Projects: map[string]*workerv1.JobAmounts{"ml": {MemoryBytes: 64 << 30}}}}}))
	becomes(`{"default": {"memory_bytes": 8589934592, "cpu_millicores": 4000}, "projects": {"ml": {"memory_bytes": 68719476736}}}`, 2)

	older := connect("older-worker", nil)
	require.NoError(t, older.Send(&workerv1.FromWorker{Protocol: 1, Body: &workerv1.FromWorker_Heartbeat{Heartbeat: &workerv1.Heartbeat{}}}))
	_, err := older.Recv()
	require.NoError(t, err, "the port answers a worker that tells no maximum")
	got, events := stored("older-worker")
	assert.Nil(t, got)
	assert.Equal(t, 2, events)
}

// briefOutage is a unit of work on Postgres whose first Begin fails, as when
// the database is briefly down: down holds whether it still is.
type briefOutage struct {
	uow.UnitOfWork
	down *atomic.Bool
}

func (u briefOutage) Begin(ctx context.Context) error {
	if u.down.CompareAndSwap(true, false) {
		return errors.New("database down")
	}
	return u.UnitOfWork.Begin(ctx)
}

// A maximum Job size the database did not take is stored at the next heartbeat
// interval, since the worker tells it only once, and is not stored again after
// that.
func TestAMaximumJobSizeThatFailedToStoreIsStoredAgain(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var down atomic.Bool
	down.Store(true)
	sizes := workerconn.NewMaxJobSizes(func() uow.UnitOfWork {
		return briefOutage{UnitOfWork: postgres.NewPostgresUnitOfWork(db, logger), down: &down}
	}, "ec-test")
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0", nil, []workergrpc.Option{workergrpc.WithMaxJobSizes(sizes)},
		func(p *workergrpc.Pacing) { p.Heartbeat = 20 * time.Millisecond })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	stream, err := h.dial(t, h.register(t, "worker")).Attempts(ctx)
	require.NoError(t, err)
	msg := hello("worker", 1)
	msg.GetHello().MaxJobSizes = &workerv1.MaxJobSizes{Default: &workerv1.JobAmounts{MemoryBytes: 8 << 30, CpuMillicores: 4000}}
	require.NoError(t, stream.Send(msg))
	stored := func(t require.TestingT) (sizes *string, events int) {
		require.NoError(t, db.Get(&sizes, `SELECT max_job_sizes::text FROM worker_connections WHERE worker_id = 'worker'`))
		require.NoError(t, db.Get(&events, `SELECT count(*) FROM execution_outbox WHERE stream_name = $1`, streams.WorkerMaxJobSizeToldV1))
		return sizes, events
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got, events := stored(c)
		if assert.NotNil(c, got) {
			assert.JSONEq(c, `{"default": {"memory_bytes": 8589934592, "cpu_millicores": 4000}}`, *got)
		}
		assert.Equal(c, 1, events)
	}, 5*time.Second, 5*time.Millisecond)
	assert.False(t, down.Load(), "the first try met the outage")
	time.Sleep(100 * time.Millisecond)
	_, events := stored(t)
	assert.Equal(t, 1, events, "stored again once, then no more")
}
