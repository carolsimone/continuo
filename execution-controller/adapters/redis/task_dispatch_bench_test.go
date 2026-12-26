//go:build integration

package redis_test

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	ecredis "github.com/carolsimone/continuo/execution-controller/adapters/redis"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	ectest "github.com/carolsimone/continuo/execution-controller/test"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// BenchmarkTaskDispatch_AcceptsANewAttempt measures the dispatch handler's
// busiest path: one task.dispatch:v1 entry of a new attempt, run-controller
// knowing it as dispatched, accepted and answered queued through the binding
// against the test database. Each iteration dispatches another task.
//
//	go test -tags integration -run '^$' -bench AcceptsANewAttempt -benchtime 200x -count 10 -benchmem ./adapters/redis/
func BenchmarkTaskDispatch_AcceptsANewAttempt(b *testing.B) {
	db, cleanup := ectest.SetupPostgres(b)
	defer cleanup()
	logger := testDispatchLogger()
	newUoW := func() uow.UnitOfWork { return postgres.NewPostgresUnitOfWork(db, logger) }
	handler := ecredis.NewTaskDispatchBinding(newUoW,
		handlers.NewTaskDispatchHandler(commandcfg.Defaults(), &countedStops{}, false, logger), logger)
	runID := uuid.New()
	readyAt := nowUTC()
	dispatchedAt := readyAt.Add(time.Second)
	msgs := make([]goredis.XMessage, b.N)
	for i := range msgs {
		taskID := uuid.New()
		p := pkgevents.TaskDispatch{RunID: runID.String(), TaskID: taskID.String(), Attempt: 0, KnownStatus: "dispatched",
			ScheduleName: "daily", NodeKey: "public.orders", ProjectName: "dbt", SchemaName: "public", TableName: "orders",
			NodeType: "dbt-model", Operation: "run", ImageTag: "sha-abc", JobName: "dbt-public-orders-" + taskID.String()[:8],
			TimeoutSeconds: 3600, ReleaseID: "rel-9f2c4e71", TaskReadyAt: &readyAt, DispatchedAt: &dispatchedAt}
		outboxID := uuid.New()
		fields, err := pkgevents.TaskDispatchFields(outboxID.String(), "default", "run-controller", nowUTC(), p)
		if err != nil {
			b.Fatal(err)
		}
		values := map[string]any{"outbox_entry_id": outboxID.String()}
		for k, v := range fields {
			values[k] = v
		}
		msgs[i] = goredis.XMessage{ID: msgID(i + 1), Values: values}
	}
	ctx := context.Background()
	b.ResetTimer()
	for i := range b.N {
		if err := handler(ctx, msgs[i]); err != nil {
			b.Fatal(err)
		}
	}
}
