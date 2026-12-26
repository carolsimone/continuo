package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/adapters/postgres"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/carolsimone/continuo/run-controller/service/runreads"
)

// BenchmarkListRunAttempts measures the largest page of a run's attempts, as
// the run page, `continuo run attempts` and the chat read it: the first and
// the last page of a run with 2,000 attempts, each reported to its end by a node
// that sent 10 queries.
//
//	go test -tags integration -run '^$' -bench ListRunAttempts -benchtime 200x ./adapters/postgres/
func BenchmarkListRunAttempts(b *testing.B) {
	for _, page := range []struct {
		name   string
		offset int
	}{
		{"first-page", 0},
		{"last-page", dag2000.nodes - runreads.MaxPageSize},
	} {
		b.Run(page.name, func(b *testing.B) {
			ctx := context.Background()
			db := newTestDB(b)
			tenant := storeShape(b, db, dag2000)
			r := startScheduleRun(b, db, tenant, dag2000.schedule(), model.OperationRun)
			endEveryAttempt(b, db, tenant, r)
			attempts := runreads.NewAttempts(postgres.NewTaskAttemptReadRepository(db), ports.SystemClock{})

			b.ResetTimer()
			for range b.N {
				list, total, err := attempts.ListRunAttempts(ctx, tenant, r.RunID(), nil, runreads.MaxPageSize, page.offset)
				require.NoError(b, err)
				require.Len(b, list, runreads.MaxPageSize)
				require.Equal(b, dag2000.nodes, total)
			}
		})
	}
}

// endEveryAttempt gives every task of the started run r its attempt 0, stored
// as run-controller's dispatch and execution-controller's last report store it.
func endEveryAttempt(tb testing.TB, db *sqlx.DB, tenant string, r *run.Run) {
	tb.Helper()
	ctx := context.Background()
	now := time.Now()
	u := newPlanningUoW(db)
	require.NoError(tb, u.Begin(ctx))
	defer u.Rollback()
	tasks := u.TaskCollection(tenant)
	all, err := tasks.ListRunTasks(ctx, r.RunID())
	require.NoError(tb, err)
	var ids []uuid.UUID
	var undispatched []run.Attempt
	for _, t := range all {
		if t.DispatchedAt == nil {
			ids = append(ids, t.TaskID)
			undispatched = append(undispatched, run.Attempt{TaskID: t.TaskID, JobName: t.JobName, Status: run.AttemptDispatched, DispatchedAt: &now,
				Telemetry: &run.AttemptTelemetry{TaskReadyAt: &now}})
		}
	}
	_, err = tasks.MarkDispatched(ctx, ids, now)
	require.NoError(tb, err)
	require.NoError(tb, tasks.AddAttempts(ctx, undispatched))
	reports := reportsOfOneAttempt(measuredWith(10))
	for _, t := range all {
		a, found, err := tasks.LoadAttempt(ctx, t.TaskID, 0)
		require.NoError(tb, err)
		require.True(tb, found)
		a.Apply(reports[len(reports)-1])
		require.NoError(tb, tasks.SaveAttempt(ctx, a, now))
	}
	require.NoError(tb, u.Commit())
	_, err = db.Exec(`ANALYZE runs, tasks, task_attempts, attempt_telemetry, attempt_queries`)
	require.NoError(tb, err)
}
