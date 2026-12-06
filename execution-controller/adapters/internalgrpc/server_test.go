package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type statuses struct {
	rows []workerconn.Status
	at   time.Time
	err  error
}

func (s statuses) Statuses(context.Context) ([]workerconn.Status, time.Time, error) {
	return s.rows, s.at, s.err
}

func serve(t *testing.T, source repository.WorkerStatusReader) executionv1.WorkerQueryClient {
	t.Helper()
	srv, err := internalgrpc.NewServer("127.0.0.1:0", source, slog.New(slog.NewTextHandler(io.Discard, nil)))
	require.NoError(t, err)
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return executionv1.NewWorkerQueryClient(conn)
}

// ListWorkers answers every worker's connection as the database holds it:
// a time left unset is unset, and an unknown clock offset says so.
func TestListWorkers_AnswersEveryWorker(t *testing.T) {
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	client := serve(t, statuses{at: at, rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, Connected: true, Instance: "ec-1",
			ConnectedSince: at.Add(-time.Hour), FromAddress: "203.0.113.9:4000", Version: "0.27.0",
			CheckReport: workerconn.CheckReport{Ready: true, ClockOffset: workerconn.ClockOffset{Seconds: 2.1, Known: true}},
			RenewedAt:   at.Add(-3 * time.Second), Takeovers: 1},
		{Identity: workerconn.Identity{TenantID: "globex", WorkerID: "edge"}, ConnectedSince: at.Add(-2 * time.Hour),
			DisconnectedSince: at.Add(-time.Minute), CheckReport: workerconn.CheckReport{FailedCheck: "warehouse"}},
	}})

	resp, err := client.ListWorkers(context.Background(), &executionv1.ListWorkersRequest{})

	require.NoError(t, err)
	assert.Equal(t, at, resp.GetReadAt().AsTime())
	require.Len(t, resp.GetWorkers(), 2)
	a, g := resp.GetWorkers()[0], resp.GetWorkers()[1]
	assert.Equal(t, "acme", a.GetTenantId())
	assert.Equal(t, "worker", a.GetWorkerId())
	assert.True(t, a.GetConnected())
	assert.Equal(t, "ec-1", a.GetHeldByInstance())
	assert.Equal(t, at.Add(-time.Hour), a.GetConnectedSince().AsTime())
	assert.Nil(t, a.GetDisconnectedSince())
	assert.Equal(t, "203.0.113.9:4000", a.GetFromAddress())
	assert.Equal(t, "0.27.0", a.GetVersion())
	assert.True(t, a.GetClockOffsetKnown())
	assert.InDelta(t, 2.1, a.GetClockOffsetSeconds(), 1e-9)
	assert.Equal(t, at.Add(-3*time.Second), a.GetRenewedAt().AsTime())
	assert.True(t, a.GetReady())
	assert.Equal(t, uint64(1), a.GetTakeovers())

	assert.False(t, g.GetConnected())
	assert.Equal(t, at.Add(-time.Minute), g.GetDisconnectedSince().AsTime())
	assert.False(t, g.GetClockOffsetKnown())
	assert.Nil(t, g.GetRenewedAt())
	assert.Equal(t, "warehouse", g.GetFailedCheck())
}

// A failed read is UNAVAILABLE, so the ui says execution-controller cannot
// answer instead of showing no workers.
func TestListWorkers_AFailedReadIsUnavailable(t *testing.T) {
	client := serve(t, statuses{err: errors.New("database down")})

	_, err := client.ListWorkers(context.Background(), &executionv1.ListWorkersRequest{})

	assert.Equal(t, codes.Unavailable, status.Code(err))
}
