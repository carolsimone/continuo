//go:build integration

package workergrpc_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// numbersOf reads what the live numbers store holds of the attempt, in the Redis of
// make test-go, logged in as execution-controller.
func numbersOf(t testing.TB, attempt uuid.UUID) (model.KeptNumbers, bool) {
	t.Helper()
	const login = "continuo_execution_controller"
	client := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Username: login, Password: "local-" + login})
	defer func() { _ = client.Close() }()
	held, err := ecredis.NewLiveNumbersStore(client, time.Minute).Read(context.Background(), attempt)
	require.NoError(t, err)
	numbers, found := held[attempt]
	return numbers, found
}

// openNumbers opens a Numbers call for the attempt, and returns the port's answer.
func openNumbers(t testing.TB, client workerv1.WorkerConnectionClient, attempt string) (workerv1.WorkerConnection_NumbersClient, *workerv1.NumbersAnswer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	call, err := client.Numbers(ctx)
	require.NoError(t, err)
	require.NoError(t, call.Send(&workerv1.LiveNumbers{Attempt: attempt}))
	answer, err := call.Recv()
	require.NoError(t, err)
	return call, answer
}

// A worker's live numbers for its own attempt land in Redis, the newest in the place
// of the ones before, with the moment execution-controller took them.
func TestTheWorkersLiveNumbersLandInRedis(t *testing.T) {
	h, _ := startOutput(t)
	d := assignToWorker(t, h.db)
	call, answer := openNumbers(t, h.dial(t, h.register(t, "worker")), d.ID().String())
	assert.Empty(t, answer.GetRefused())

	require.NoError(t, call.Send(&workerv1.LiveNumbers{Stage: "runtime_start", SoFar: &workerv1.NodeTelemetry{
		Queries: []*workerv1.ListedQuery{{Position: 1, Kind: "SHOW", SentAfter: durationpb.New(time.Second), Time: durationpb.New(time.Millisecond)}}}}))
	require.NoError(t, call.Send(&workerv1.LiveNumbers{Stage: "warehouse_time", MemoryBytes: new(int64(640)), SameQueries: true,
		Waiting: &workerv1.WaitingQuery{Position: 2, Kind: "INSERT", Time: durationpb.New(10 * time.Second)},
		SoFar:   &workerv1.NodeTelemetry{CpuTime: durationpb.New(4 * time.Second), QueryTotals: []*workerv1.QueryTotals{{Kind: "SHOW", Count: 1, Time: durationpb.New(time.Millisecond)}}}}))
	require.NoError(t, call.CloseSend())
	_, err := call.Recv()
	require.ErrorIs(t, err, io.EOF, "the call ends once every message is stored")

	got, found := numbersOf(t, d.ID())
	require.True(t, found)
	assert.WithinDuration(t, time.Now(), got.At, 10*time.Second)
	assert.Equal(t, pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageWarehouseTime, MemoryBytes: new(int64(640)),
		Waiting: &pkgmodel.WaitingQuery{Position: 2, Kind: "INSERT", Time: 10 * time.Second},
		SoFar: pkgmodel.NodeTelemetry{CPUTime: new(4 * time.Second),
			QueryTotals: []pkgmodel.QueryTotals{{Kind: "SHOW", Count: 1, Time: time.Millisecond}},
			Queries:     []pkgmodel.ListedQuery{{Position: 1, Kind: "SHOW", SentAfter: time.Second, Time: time.Millisecond}}}}, got.LiveNumbers)
}

// watchAtAnotherInstance opens a watch of d on the internal port of another instance
// of execution-controller, which shares Redis and Postgres with the worker port.
func watchAtAnotherInstance(t *testing.T, h *harness, d *model.Deployment) executionv1.WorkerQuery_WatchOutputClient {
	t.Helper()
	const login = "continuo_execution_controller"
	client := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Username: login, Password: "local-" + login})
	t.Cleanup(func() { _ = client.Close() })
	quiet := slog.New(slog.DiscardHandler)
	live := liveoutput.New(liveoutput.Config{ReadWait: 10 * time.Millisecond, NumbersEvery: 10 * time.Millisecond},
		ecredis.NewLiveOutputBuffer(client, 2<<20, time.Minute), ecredis.NewLiveNumbersStore(client, time.Minute), postgres.NewAttemptWatchReader(h.db), quiet)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := internalgrpc.NewServer(lis, nil, quiet, internalgrpc.WithLiveOutput(live))
	go func() { _ = server.Start() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(func() { cancel(); _ = server.Shutdown(context.Background()) })
	conn, err := grpc.NewClient(server.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	watch, err := executionv1.NewWorkerQueryClient(conn).WatchOutput(ctx, &executionv1.WatchOutputRequest{TaskId: d.Command().TaskID})
	require.NoError(t, err)
	return watch
}

// What a worker sends on a Numbers call reaches a watch at any instance, as events of
// their own: the query list when it changed, and the numbers.
func TestTheWorkersLiveNumbersReachAWatchAtAnotherInstance(t *testing.T) {
	h, _ := startOutput(t)
	d := assignToWorker(t, h.db)
	call, answer := openNumbers(t, h.dial(t, h.register(t, "worker")), d.ID().String())
	require.Empty(t, answer.GetRefused())
	watch := watchAtAnotherInstance(t, h, d)
	// next returns the next numbers of the watch, with the query list when one came
	// ahead of them.
	next := func() (list *executionv1.QueryList, numbers *executionv1.LiveNumbers) {
		for {
			event, err := watch.Recv()
			require.NoError(t, err)
			if event.GetQueries() != nil {
				list = event.GetQueries()
			}
			if event.GetNumbers() != nil {
				return list, event.GetNumbers()
			}
		}
	}

	require.NoError(t, call.Send(&workerv1.LiveNumbers{Stage: "runtime_work", MemoryBytes: new(int64(640)), SoFar: &workerv1.NodeTelemetry{
		Queries: []*workerv1.ListedQuery{{Position: 1, Kind: "SHOW", SentAfter: durationpb.New(time.Second), Time: durationpb.New(250 * time.Millisecond)}}}}))
	list, numbers := next()
	require.Len(t, list.GetQueries(), 1)
	assert.Equal(t, "SHOW", list.GetQueries()[0].GetKind())
	assert.InDelta(t, 250, list.GetQueries()[0].GetMilliseconds(), 0)
	assert.Equal(t, "runtime_work", numbers.GetStage())
	assert.Equal(t, int64(640), numbers.GetMemoryBytes())

	require.NoError(t, call.Send(&workerv1.LiveNumbers{Stage: "warehouse_time", MemoryBytes: new(int64(700)), SameQueries: true, SoFar: &workerv1.NodeTelemetry{}}))
	list, numbers = next()
	assert.Nil(t, list, "a list that did not change is not sent again")
	assert.Equal(t, "warehouse_time", numbers.GetStage())
	assert.Equal(t, int64(700), numbers.GetMemoryBytes())
}

// Live numbers for another worker's attempt, or for no attempt, are refused, and
// Redis takes none of them.
func TestLiveNumbersForAnotherWorkersAttemptAreRefused(t *testing.T) {
	h, _ := startOutput(t)
	d := assignToWorker(t, h.db)
	client := h.dial(t, h.register(t, "other"))
	for _, attempt := range []string{d.ID().String(), uuid.NewString(), "not-an-id"} {
		call, answer := openNumbers(t, client, attempt)
		assert.NotEmpty(t, answer.GetRefused(), "attempt %s", attempt)
		_, err := call.Recv()
		assert.ErrorIs(t, err, io.EOF, "the port ends a refused call")
	}
	_, found := numbersOf(t, d.ID())
	assert.False(t, found)
}

// Numbers the port cannot take end the call with a status that says why: of no known
// stage, over the protocol's size, or without the query list Redis does not hold. The
// first numbers of the worker's next call carry that list.
func TestLiveNumbersThePortCannotTakeEndTheCall(t *testing.T) {
	h, _ := startOutput(t)
	client := h.dial(t, h.register(t, "worker"))
	for name, c := range map[string]struct {
		numbers *workerv1.LiveNumbers
		code    codes.Code
	}{
		"no known stage": {&workerv1.LiveNumbers{Stage: "lunch"}, codes.InvalidArgument},
		"too large":      {&workerv1.LiveNumbers{Stage: "runtime", Waiting: &workerv1.WaitingQuery{Kind: strings.Repeat("x", workerprotocol.NumbersBytes)}}, codes.InvalidArgument},
		"no list held":   {&workerv1.LiveNumbers{Stage: "runtime", SameQueries: true}, codes.Unavailable},
		"nothing in it":  {&workerv1.LiveNumbers{}, codes.InvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			d := assignToWorker(t, h.db)
			call, answer := openNumbers(t, client, d.ID().String())
			require.Empty(t, answer.GetRefused())
			require.NoError(t, call.Send(c.numbers))
			_, err := call.Recv()
			assert.Equal(t, c.code, status.Code(err), "%v", err)
			_, found := numbersOf(t, d.ID())
			assert.False(t, found)
		})
	}
}

// A tenant's live numbers count toward the rate of its live output: numbers above it
// wait.
func TestATenantsLiveNumbersCountTowardItsOutputRate(t *testing.T) {
	slow := unlimited
	slow.OutputBytesPerSecond = 16 << 10
	h, _ := startOutput(t, withQuotas(slow, nil))
	d := assignToWorker(t, h.db)
	call, answer := openNumbers(t, h.dial(t, h.register(t, "worker")), d.ID().String())
	require.Empty(t, answer.GetRefused())
	start := time.Now()
	for range 2 {
		require.NoError(t, call.Send(&workerv1.LiveNumbers{Stage: "runtime", Waiting: &workerv1.WaitingQuery{Kind: strings.Repeat("x", 16<<10)}}))
	}
	require.NoError(t, call.CloseSend())
	_, err := call.Recv()
	require.ErrorIs(t, err, io.EOF)
	assert.GreaterOrEqual(t, time.Since(start), 900*time.Millisecond, "the second 16 KiB wait a second for the rate of 16 KiB a second")
}
