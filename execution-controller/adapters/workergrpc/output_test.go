//go:build integration

package workergrpc_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/adapters/workergrpc"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/testdeps"
)

// startOutput starts a worker port that takes live output into the Redis
// of make test-go, logged in as execution-controller, over the attempts of
// the test's Postgres; it returns the buffer, to read what the port took.
func startOutput(t testing.TB, extra ...workergrpc.Option) (*harness, *ecredis.LiveOutputBuffer) {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		testdeps.Unavailable(t, "REDIS_ADDR not set — skipping the live output tests")
	}
	const login = "continuo_execution_controller"
	client := goredis.NewClient(&goredis.Options{Addr: addr, Username: login, Password: "local-" + login})
	t.Cleanup(func() { _ = client.Close() })
	db, cleanup := ectest.SetupPostgres(t)
	t.Cleanup(cleanup)
	buffer := ecredis.NewLiveOutputBuffer(client, 2<<20, time.Minute)
	quiet := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	live := liveoutput.New(liveoutput.Config{}, buffer, ecredis.NewLiveNumbersStore(client, time.Minute), postgres.NewAttemptWatchReader(db), quiet)
	h := serveWith(t, db, newWorkerPKI(t), "ec-test", "0.27.0", nil, append([]workergrpc.Option{workergrpc.WithLiveOutput(live)}, extra...))
	return h, buffer
}

// A worker's output for its own attempt lands in the live buffer: the
// container's start, its bytes at their positions, its end. A second call
// for the same container is answered with what the buffer holds.
func TestTheWorkersOutputLandsInTheLiveBuffer(t *testing.T) {
	h, buffer := startOutput(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	ctx := context.Background()
	started := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)

	call, err := h.dial(t, cert).Output(ctx)
	require.NoError(t, err)
	require.NoError(t, call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.New(started)}))
	answer, err := call.Recv()
	require.NoError(t, err)
	assert.Empty(t, answer.GetRefused())
	assert.Zero(t, answer.GetStoredUpTo())
	require.NoError(t, call.Send(&workerv1.OutputChunk{Offset: 0, Data: []byte("Running with dbt\n")}))
	require.NoError(t, call.Send(&workerv1.OutputChunk{Offset: 17, Data: []byte("1 of 1 OK\n")}))
	require.NoError(t, call.CloseSend())
	_, err = call.Recv()
	require.ErrorIs(t, err, io.EOF, "the call ends once every message is stored")

	again, err := h.dial(t, cert).Output(ctx)
	require.NoError(t, err)
	require.NoError(t, again.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.New(started)}))
	answer, err = again.Recv()
	require.NoError(t, err)
	assert.Equal(t, uint64(27), answer.GetStoredUpTo())
	require.NoError(t, again.Send(&workerv1.OutputChunk{End: &workerv1.OutputEnd{ExitCode: 0, Reason: "Completed", FinishedAt: timestamppb.New(started.Add(time.Minute))}}))
	require.NoError(t, again.CloseSend())
	_, err = again.Recv()
	require.ErrorIs(t, err, io.EOF)

	entries, err := buffer.Read(ctx, d.ID(), "", 0)
	require.NoError(t, err)
	var kinds []model.OutputKind
	var printed string
	for _, e := range entries {
		kinds = append(kinds, e.Kind)
		printed += string(e.Data)
	}
	assert.Equal(t, []model.OutputKind{model.OutputStarted, model.OutputPrinted, model.OutputPrinted, model.OutputEnded}, kinds)
	assert.Equal(t, "Running with dbt\n1 of 1 OK\n", printed)
	assert.Equal(t, uint64(17), entries[2].Offset)
	assert.True(t, entries[0].At.Equal(started))
	assert.Equal(t, "Completed", entries[3].Reason)
	assert.True(t, entries[3].At.Equal(started.Add(time.Minute)))
}

// The end of a container the worker knows no end time of carries the zero time,
// and lands in the live buffer with no time.
func TestAnEndWithTheZeroTimeLandsInTheLiveBufferWithNoTime(t *testing.T) {
	h, buffer := startOutput(t)
	cert := h.register(t, "worker")
	d := assignToWorker(t, h.db)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	call, err := h.dial(t, cert).Output(ctx)
	require.NoError(t, err)
	require.NoError(t, call.Send(&workerv1.OutputChunk{Attempt: d.ID().String(), Container: "dbt-job", StartedAt: timestamppb.Now()}))
	_, err = call.Recv()
	require.NoError(t, err)

	require.NoError(t, call.Send(&workerv1.OutputChunk{End: &workerv1.OutputEnd{ExitCode: 137, Reason: "ContainerStatusUnknown",
		FinishedAt: timestamppb.New(time.Time{})}}))
	require.NoError(t, call.CloseSend())
	_, err = call.Recv()
	require.ErrorIs(t, err, io.EOF)

	entries, err := buffer.Read(ctx, d.ID(), "", 0)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	assert.Equal(t, model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded, ExitCode: 137, Reason: "ContainerStatusUnknown"},
		entries[1].OutputPiece)
}

// Output for another worker's attempt, or for no attempt, is refused, and
// the buffer takes none of it.
func TestOutputForAnotherWorkersAttemptIsRefused(t *testing.T) {
	h, buffer := startOutput(t)
	d := assignToWorker(t, h.db)
	other := h.register(t, "other")
	ctx := context.Background()
	for _, att := range []string{d.ID().String(), uuid.NewString(), "not-an-id"} {
		call, err := h.dial(t, other).Output(ctx)
		require.NoError(t, err)
		require.NoError(t, call.Send(&workerv1.OutputChunk{Attempt: att, Container: "dbt-job", StartedAt: timestamppb.Now()}))
		answer, err := call.Recv()
		require.NoError(t, err)
		assert.NotEmpty(t, answer.GetRefused(), "attempt %s", att)
		_, err = call.Recv()
		assert.True(t, errors.Is(err, io.EOF), "the port ends a refused call")
	}
	entries, err := buffer.Read(ctx, d.ID(), "", 0)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
