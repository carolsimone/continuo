package internalgrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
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
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, source, slog.New(slog.NewTextHandler(io.Discard, nil)))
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

// ListWorkers carries the last result of each of a worker's checks, a time
// left unset while its check has not run, and a check that is off marked off.
func TestListWorkers_CarriesEachChecksResult(t *testing.T) {
	at := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	client := serve(t, statuses{at: at, rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, CheckReport: workerconn.CheckReport{FailedCheck: "warehouse",
			Checks: []workerconn.CheckResult{
				{Check: pkgmodel.WorkerCheckKubernetesPermissions, Passed: true, CheckedAt: at},
				{Check: pkgmodel.WorkerCheckWarehouse, Problem: "the login of sales (warehouse) cannot reach the warehouse", CheckedAt: at, Running: true},
				{Check: pkgmodel.WorkerCheckQuota, Problem: "not checked yet"},
				{Check: pkgmodel.WorkerCheckNetworkPolicy, Off: true, Problem: "switched off: no Job network policy"}}}},
	}})

	resp, err := client.ListWorkers(context.Background(), &executionv1.ListWorkersRequest{})

	require.NoError(t, err)
	got := resp.GetWorkers()[0].GetChecks()
	require.Len(t, got, 4)
	assert.Equal(t, []any{"network_policy", false, "switched off: no Job network policy", true},
		[]any{got[3].GetCheck(), got[3].GetPassed(), got[3].GetProblem(), got[3].GetOff()}, "a check that is off says so")
	assert.False(t, got[0].GetOff())
	assert.Equal(t, []any{"kubernetes_permissions", true, "", at, false},
		[]any{got[0].GetCheck(), got[0].GetPassed(), got[0].GetProblem(), got[0].GetCheckedAt().AsTime(), got[0].GetRunning()})
	assert.Equal(t, []any{"warehouse", false, "the login of sales (warehouse) cannot reach the warehouse", true},
		[]any{got[1].GetCheck(), got[1].GetPassed(), got[1].GetProblem(), got[1].GetRunning()})
	assert.Nil(t, got[2].GetCheckedAt())
}

// RunWorkerChecks records the request for a worker execution-controller
// knows, which the instance holding its lease then sends; an unknown worker
// is NOT_FOUND and a request that names no worker INVALID_ARGUMENT.
func TestRunWorkerChecks_RecordsTheRequest(t *testing.T) {
	requests := fakes.NewFakeWorkerCheckRequests()
	known := workerconn.Identity{TenantID: "acme", WorkerID: "worker"}
	lease := requests.Connect(t, "ec-1", known)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, slog.New(slog.NewTextHandler(io.Discard, nil)),
		internalgrpc.WithCheckRequests(requests))
	go func() { _ = srv.Start() }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := executionv1.NewWorkerQueryClient(conn)

	_, err = client.RunWorkerChecks(context.Background(), &executionv1.RunWorkerChecksRequest{TenantId: "acme", WorkerId: "worker"})
	require.NoError(t, err)
	taken, err := requests.TakeRequests(context.Background(), "ec-1", []workerconn.Lease{lease})
	require.NoError(t, err)
	assert.Equal(t, []workerconn.Identity{known}, taken)

	_, err = client.RunWorkerChecks(context.Background(), &executionv1.RunWorkerChecksRequest{TenantId: "acme", WorkerId: "gone"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	_, err = client.RunWorkerChecks(context.Background(), &executionv1.RunWorkerChecksRequest{TenantId: "acme"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

// A port given no check requests answers RunWorkerChecks UNIMPLEMENTED.
func TestRunWorkerChecks_WithoutRequestsIsUnimplemented(t *testing.T) {
	client := serve(t, statuses{})
	_, err := client.RunWorkerChecks(context.Background(), &executionv1.RunWorkerChecksRequest{TenantId: "acme", WorkerId: "worker"})
	assert.Equal(t, codes.Unimplemented, status.Code(err))
}
