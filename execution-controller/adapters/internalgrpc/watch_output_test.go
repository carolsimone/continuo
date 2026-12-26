package internalgrpc_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// watchRig is an internal port over the live output service, whose buffer,
// numbers and attempt reader are the contract-held fakes, with one production
// attempt of worker w1, accepted at accepted.
type watchRig struct {
	client   executionv1.WorkerQueryClient
	server   *internalgrpc.Server
	buffer   *fakes.FakeLiveOutputBuffer
	numbers  *fakes.FakeLiveNumbersStore
	attempts *fakes.FakeAttemptWatchReader
	live     *liveoutput.Service
	taskID   uuid.UUID
	attempt  model.WatchedAttempt
}

var accepted = time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

func serveWatch(t *testing.T) watchRig {
	t.Helper()
	r := watchRig{buffer: fakes.NewFakeLiveOutputBuffer(1 << 20), numbers: fakes.NewFakeLiveNumbersStore(), attempts: fakes.NewFakeAttemptWatchReader(), taskID: uuid.New()}
	r.attempt = model.WatchedAttempt{ID: uuid.New(), TenantID: "acme", WorkerID: "w1", AcceptedAt: &accepted,
		Status: pkgmodel.AttemptStatusRunning, WorkerUp: true}
	r.attempts.Put(t, r.taskID, 0, r.attempt)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	r.live = liveoutput.New(liveoutput.Config{Poll: 20 * time.Millisecond, ReadWait: 10 * time.Millisecond, Drain: 100 * time.Millisecond},
		r.buffer, r.numbers, r.attempts, quiet)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, quiet, internalgrpc.WithLiveOutput(r.live))
	r.server = srv
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	r.client = executionv1.NewWorkerQueryClient(conn)
	return r
}

func (r watchRig) take(t *testing.T, pieces ...model.OutputPiece) {
	t.Helper()
	ctx := context.Background()
	_, refused, err := r.live.Open(ctx, workerconn.Identity{TenantID: "acme", WorkerID: "w1"}, r.attempt.ID, "dbt-job", accepted)
	require.NoError(t, err)
	require.Empty(t, refused)
	for _, p := range pieces {
		require.NoError(t, r.live.Take(ctx, r.attempt.ID, p))
	}
}

// recvUntil reads events until one matches, and returns every event read.
func recvUntil(t *testing.T, call executionv1.WorkerQuery_WatchOutputClient, match func(*executionv1.OutputEvent) bool) []*executionv1.OutputEvent {
	t.Helper()
	var got []*executionv1.OutputEvent
	for {
		e, err := call.Recv()
		require.NoError(t, err)
		got = append(got, e)
		if match(e) {
			return got
		}
	}
}

// A watch receives the attempt's acceptance, its worker's connection, then
// each buffer entry with its cursor, and, once the attempt ended, its status,
// after which the call ends.
func TestWatchOutput_SendsTheEntriesThenTheEnd(t *testing.T) {
	r := serveWatch(t)
	r.take(t, model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Data: []byte("Running with dbt\n")})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	call, err := r.client.WatchOutput(ctx, &executionv1.WatchOutputRequest{TaskId: r.taskID.String(), Attempt: 0})
	require.NoError(t, err)
	got := recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetPrinted() != nil })

	var sawAccepted, sawUp, sawStart bool
	for _, e := range got {
		switch {
		case e.GetAccepted() != nil:
			sawAccepted = e.GetAccepted().GetAt().AsTime().Equal(accepted)
		case e.GetConnection() != nil:
			sawUp = e.GetConnection().GetUp() && e.GetConnection().GetWorkerId() == "w1"
		case e.GetContainerStarted() != nil:
			sawStart = e.GetContainerStarted().GetContainer() == "dbt-job" && e.GetContainerStarted().GetCursor() != ""
		}
	}
	assert.True(t, sawAccepted, "the acceptance")
	assert.True(t, sawUp, "the connection")
	assert.True(t, sawStart, "the container's start")
	printed := got[len(got)-1].GetPrinted()
	assert.Equal(t, "Running with dbt\n", string(printed.GetData()))
	assert.Equal(t, "dbt-job", printed.GetContainer())
	assert.Zero(t, printed.GetOffset())
	assert.NotEmpty(t, printed.GetCursor())

	r.take(t, model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded, At: accepted.Add(time.Minute), ExitCode: 1, Reason: "Error"})
	r.attempt.Status = pkgmodel.AttemptStatusFailed
	r.attempts.Set(r.attempt)
	got = recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetEnded() != nil })
	var ended *executionv1.ContainerEnded
	for _, e := range got {
		if e.GetContainerEnded() != nil {
			ended = e.GetContainerEnded()
		}
	}
	require.NotNil(t, ended)
	assert.Equal(t, int32(1), ended.GetExitCode())
	assert.Equal(t, "Error", ended.GetReason())
	assert.Equal(t, "failed", got[len(got)-1].GetEnded().GetStatus())
	_, err = call.Recv()
	assert.ErrorIs(t, err, io.EOF, "the call ends after the attempt's end")
}

// A watch from a cursor starts after that entry.
func TestWatchOutput_FromACursor(t *testing.T) {
	r := serveWatch(t)
	r.take(t, model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Data: []byte("one\n")},
		model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Offset: 4, Data: []byte("two\n")})
	entries, err := r.buffer.Read(context.Background(), r.attempt.ID, "", 0)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	call, err := r.client.WatchOutput(ctx, &executionv1.WatchOutputRequest{TaskId: r.taskID.String(), After: entries[1].Cursor})
	require.NoError(t, err)
	got := recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetPrinted() != nil })
	assert.Equal(t, "two\n", string(got[len(got)-1].GetPrinted().GetData()), "the first printed entry after the cursor")
	for _, e := range got {
		assert.Nil(t, e.GetContainerStarted(), "the start lies before the cursor")
	}
}

// A watch of an attempt execution-controller does not hold is NOT_FOUND; a
// task id that is no id, or a cursor of no entry's form, INVALID_ARGUMENT.
func TestWatchOutput_RefusesWhatItCannotWatch(t *testing.T) {
	r := serveWatch(t)
	for name, c := range map[string]struct {
		req  *executionv1.WatchOutputRequest
		code codes.Code
	}{
		"no such attempt":             {&executionv1.WatchOutputRequest{TaskId: uuid.NewString()}, codes.NotFound},
		"another attempt":             {&executionv1.WatchOutputRequest{TaskId: r.taskID.String(), Attempt: 3}, codes.NotFound},
		"a task that is no id":        {&executionv1.WatchOutputRequest{TaskId: "orders"}, codes.InvalidArgument},
		"a cursor that is no entry's": {&executionv1.WatchOutputRequest{TaskId: r.taskID.String(), After: "x"}, codes.InvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			call, err := r.client.WatchOutput(context.Background(), c.req)
			require.NoError(t, err)
			_, err = call.Recv()
			assert.Equal(t, c.code, status.Code(err), "%v", err)
		})
	}
}

// Shutting the internal port down ends the watches it serves, so it does
// not wait for them to end on their own.
func TestWatchOutput_ShutdownEndsAWatch(t *testing.T) {
	r := serveWatch(t)
	call, err := r.client.WatchOutput(context.Background(), &executionv1.WatchOutputRequest{TaskId: r.taskID.String()})
	require.NoError(t, err)
	recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetConnection() != nil })
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	began := time.Now()
	require.NoError(t, r.server.Shutdown(ctx))
	assert.Less(t, time.Since(began), time.Second)
	_, err = call.Recv()
	assert.Error(t, err, "the watch ended with the port")
}

// A watch receives the attempt's live numbers as events of their own: its query list,
// then the numbers that came with it, with what is missing left unset.
func TestWatchOutput_SendsTheLiveNumbers(t *testing.T) {
	r := serveWatch(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	example := portstest.LiveNumbersExample()
	require.NoError(t, r.numbers.Keep(ctx, r.attempt.ID, example))
	call, err := r.client.WatchOutput(ctx, &executionv1.WatchOutputRequest{TaskId: r.taskID.String()})
	require.NoError(t, err)
	got := recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetNumbers() != nil })
	require.GreaterOrEqual(t, len(got), 2)
	assertSent(t, &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Queries{Queries: &executionv1.QueryList{Queries: []*executionv1.ListedQuery{
		{Position: 1, Kind: "SHOW", SentAfterMilliseconds: 1000, Milliseconds: 750, BeforeCodeStart: true},
		{Position: 2, Kind: "CREATE", Table: "analytics.orders", SentAfterMilliseconds: 2000, Milliseconds: 1250, Rows: new(int64(0)), Failed: true},
	}}}}, got[len(got)-2])
	assertSent(t, &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Numbers{Numbers: &executionv1.LiveNumbers{
		At: timestamppb.New(example.At), Stage: "warehouse_time", MemoryBytes: new(int64(671088640)), MemoryPeakBytes: new(int64(734003200)),
		CpuTimeMilliseconds: new(int64(70000)), RuntimeStartMilliseconds: new(int64(1250)), WarehouseTimeMilliseconds: new(int64(12000)), RuntimeWorkMilliseconds: new(int64(0)),
		Waiting:     &executionv1.WaitingQuery{Position: 3, Kind: "INSERT", Milliseconds: 10000.25},
		QueryTotals: []*executionv1.QueryTotals{{Kind: "SHOW", Count: 1, Milliseconds: 750}, {Kind: "CREATE", Count: 1, Milliseconds: 1250, Rows: new(int64(0))}},
	}}}, got[len(got)-1])

	bare := model.KeptNumbers{At: example.At.Add(time.Second), LiveNumbers: pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntime}}
	require.NoError(t, r.numbers.Keep(ctx, r.attempt.ID, bare))
	got = recvUntil(t, call, func(e *executionv1.OutputEvent) bool { return e.GetNumbers() != nil })
	require.GreaterOrEqual(t, len(got), 2)
	assertSent(t, &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Queries{Queries: &executionv1.QueryList{}}}, got[len(got)-2])
	assertSent(t, &executionv1.OutputEvent{Event: &executionv1.OutputEvent_Numbers{Numbers: &executionv1.LiveNumbers{
		At: timestamppb.New(bare.At), Stage: "runtime"}}}, got[len(got)-1])
}

// assertSent requires got to be want.
func assertSent(t *testing.T, want, got *executionv1.OutputEvent) {
	t.Helper()
	assert.True(t, proto.Equal(want, got), "want %v\ngot  %v", want, got)
}
