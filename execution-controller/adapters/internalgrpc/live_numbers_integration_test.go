//go:build integration

package internalgrpc_test

import (
	"context"
	"log/slog"
	"net"
	"os"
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

	"github.com/carolsimone/continuo/execution-controller/adapters/internalgrpc"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	"github.com/carolsimone/continuo/pkg/events"
)

// ListLiveNumbers over the real Postgres and Redis sends the numbers Redis keeps of
// each attempt of the caller's tenant, and is UNAVAILABLE when Redis does not answer.
func TestListLiveNumbers_ReadsPostgresAndRedis(t *testing.T) {
	db, cleanup := ectest.SetupPostgres(t)
	defer cleanup()
	const login = "continuo_execution_controller"
	rdb := goredis.NewClient(&goredis.Options{Addr: os.Getenv("REDIS_ADDR"), Username: login, Password: "local-" + login})
	store := ecredis.NewLiveNumbersStore(rdb, time.Minute)
	live := liveoutput.New(liveoutput.Config{}, nil, store, postgres.NewAttemptWatchReader(db), slog.New(slog.DiscardHandler))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := internalgrpc.NewServer(lis, statuses{}, slog.New(slog.DiscardHandler), internalgrpc.WithLiveOutput(live))
	go func() { _ = srv.Start() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	client := executionv1.NewWorkerQueryClient(conn)

	put := func(tenant string, attempt int, memory int64) model.TaskAttempt {
		id, named := uuid.New(), model.TaskAttempt{TaskID: uuid.New(), Attempt: attempt}
		_, err := db.Exec(`INSERT INTO deployments (id, task_id, run_id, job_params, next_attempt_at, tenant_id)
			VALUES ($1, $2, $3, jsonb_build_object('attempt', $4::int, 'job_name', 'dbt-orders'), now(), $5)`, id, named.TaskID, uuid.New(), attempt, tenant)
		require.NoError(t, err)
		if memory > 0 {
			numbers := portstest.LiveNumbersExample()
			numbers.MemoryBytes = &memory
			require.NoError(t, store.Keep(t.Context(), id, numbers))
		}
		return named
	}
	orders, customers := put(events.DefaultTenantID, 0, 1), put(events.DefaultTenantID, 3, 2)
	silent, foreign := put(events.DefaultTenantID, 0, 0), put("globex", 0, 4)

	got, err := listLiveNumbers(t, client, ref(orders), ref(customers), ref(silent), ref(foreign))
	require.NoError(t, err)
	memory := map[model.TaskAttempt]int64{}
	for named, answer := range got {
		memory[named] = answer.GetNumbers().GetMemoryBytes()
		assert.Len(t, answer.GetQueries().GetQueries(), 2)
	}
	assert.Equal(t, map[model.TaskAttempt]int64{orders: 1, customers: 2}, memory)

	require.NoError(t, rdb.Close())
	_, err = listLiveNumbers(t, client, ref(orders))
	assert.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
}
