package repositorytest

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// AttemptStore is the part of a run.TaskCollection that keeps the attempts of
// its tasks, with the read and the deletion of their query lists, which the suite
// can plant tasks in. A store is bound to an open transaction, so its writes
// work; whatever the suite stores is gone when its test ends.
type AttemptStore interface {
	LoadAttempt(ctx context.Context, taskID uuid.UUID, attempt int32) (run.Attempt, bool, error)
	SaveAttempt(ctx context.Context, a run.Attempt, savedAt time.Time) error
	AddAttempts(ctx context.Context, attempts []run.Attempt) error
	FailureReasons(ctx context.Context, taskID uuid.UUID) ([]model.FailureReason, error)
	repository.QueryListReader
	repository.QueryListRepository
	// Tenant is the tenant whose attempts the store keeps.
	Tenant() string
	// PlantTask stores a dispatched task that has no attempt and returns its id.
	PlantTask(t *testing.T) uuid.UUID
}

// RunAttemptContract holds the implementation newStore builds to the behaviour
// every store of attempts shares. Each test gets a store of its own from
// newStore.
func RunAttemptContract(t *testing.T, newStore func(t *testing.T) AttemptStore) {
	t.Helper()
	ctx := context.Background()
	at := func(ms int) *time.Time {
		moment := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
		return &moment
	}
	dispatched := func(taskID uuid.UUID, number int32, telemetry *run.AttemptTelemetry) run.Attempt {
		return run.Attempt{TaskID: taskID, Number: number, JobName: "job-" + taskID.String()[:8],
			Status: run.AttemptDispatched, DispatchedAt: at(1500), Timeout: 90 * time.Minute, Telemetry: telemetry}
	}
	load := func(t *testing.T, store AttemptStore, taskID uuid.UUID, number int32) run.Attempt {
		t.Helper()
		a, found, err := store.LoadAttempt(ctx, taskID, number)
		require.NoError(t, err)
		require.True(t, found, "the store holds attempt %d of task %s", number, taskID)
		return timesInUTC(a)
	}

	t.Run("attempts added in one call are loaded as they were added, each with its own node telemetry", func(t *testing.T) {
		store := newStore(t)
		waited, retried, keepsNone := store.PlantTask(t), store.PlantTask(t), store.PlantTask(t)
		added := []run.Attempt{
			dispatched(waited, 0, &run.AttemptTelemetry{TaskReadyAt: at(0)}),
			dispatched(retried, 1, &run.AttemptTelemetry{}),
			dispatched(keepsNone, 0, nil),
			dispatched(waited, 1, &run.AttemptTelemetry{}),
		}

		require.NoError(t, store.AddAttempts(ctx, added))

		for _, a := range added {
			assert.Equal(t, a, load(t, store, a.TaskID, a.Number))
		}
	})

	t.Run("a save replaces what the attempt holds, but not what its dispatch settled", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{
			dispatched(taskID, 0, &run.AttemptTelemetry{TaskReadyAt: at(0)}), dispatched(taskID, 1, &run.AttemptTelemetry{}),
		}))
		first := dispatched(taskID, 0, &run.AttemptTelemetry{JobCreatedAt: at(1610), PodName: "orders-a"})
		other := dispatched(taskID, 1, &run.AttemptTelemetry{JobCreatedAt: at(1610), PodName: "orders-a"})
		require.NoError(t, store.SaveAttempt(ctx, first, *at(1700)))
		require.NoError(t, store.SaveAttempt(ctx, other, *at(1700)))
		seconds, code, limit := 5.25, int32(1), int64(1<<30)
		class, reason, message := string(model.FailureClassTask), string(model.FailureReasonExitCode), "exit 1"
		logKey, results, cache, why := "logs/0.log", "s3://results/0.json", "miss", "no parse yet"
		saved := run.Attempt{TaskID: taskID, Number: 0, JobName: "job-renamed", Status: run.AttemptFailed,
			FailureClass: &class, FailureReason: &reason, ErrorMessage: &message,
			DispatchedAt: at(7000), QueuedAt: at(1650), StartedAt: at(4000), FinishedAt: at(9000), Timeout: time.Minute,
			ExecutionSeconds: &seconds, ExitCode: &code,
			LogS3Key: &logKey, RunResultsURI: &results, ParseCache: &cache, ParseCacheReason: &why,
			Telemetry: &run.AttemptTelemetry{TaskReadyAt: at(8000), JobCreatedAt: at(1620), PodHasMachineAt: at(2020),
				PodName: "orders-b", MachineName: "machine-1", MemoryLimitBytes: &limit},
		}

		require.NoError(t, store.SaveAttempt(ctx, saved, *at(9350)))

		want := saved
		want.DispatchedAt, want.Timeout = at(1500), 90*time.Minute
		telemetry := *saved.Telemetry
		telemetry.TaskReadyAt = at(0)
		want.Telemetry = &telemetry
		assert.Equal(t, want, load(t, store, taskID, 0))
		assert.Equal(t, other, load(t, store, taskID, 1), "the other attempt of the task is left as it is")
	})

	t.Run("a save never makes an attempt keep node telemetry, and one without any leaves it as it is", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		told := &run.AttemptTelemetry{JobCreatedAt: at(1620), PodName: "orders-a"}
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{
			dispatched(taskID, 0, nil), dispatched(taskID, 1, &run.AttemptTelemetry{}),
		}))
		refused := dispatched(taskID, 2, told)

		require.NoError(t, store.SaveAttempt(ctx, dispatched(taskID, 0, told), *at(2000)))
		require.NoError(t, store.SaveAttempt(ctx, dispatched(taskID, 1, told), *at(2000)))
		require.NoError(t, store.SaveAttempt(ctx, dispatched(taskID, 1, nil), *at(2000)))
		require.NoError(t, store.SaveAttempt(ctx, refused, *at(2000)))

		assert.Nil(t, load(t, store, taskID, 0).Telemetry)
		assert.Equal(t, told, load(t, store, taskID, 1).Telemetry)
		inserted := load(t, store, taskID, 2)
		assert.Nil(t, inserted.Telemetry, "an attempt a save stores first was never dispatched")
		assert.Zero(t, inserted.Timeout, "nor given a timeout")
	})

	t.Run("an attempt is loaded with everything its pod told but its query list", func(t *testing.T) {
		store := newStore(t)
		cpu, start, warehouse, work := 6412345*time.Microsecond, 8086488*time.Microsecond, 16300512*time.Microsecond, 3197*time.Millisecond
		memory, rows, none := int64(412876800), int64(1250000), int64(0)
		totals := []model.QueryTotals{
			{Kind: "SELECT", Count: 2, Time: 4100512 * time.Microsecond, Rows: &rows},
			{Kind: "CREATE", Count: 1, Time: 12200 * time.Millisecond, Rows: &none},
			{Kind: "OTHER", Count: 1},
		}
		queries := []model.ListedQuery{{Position: 1, Kind: "SELECT", Table: "marts.orders", SentAfter: time.Second, Time: warehouse}}
		for name, told := range map[string]run.AttemptTelemetry{
			"every number": {MainContainerStartedAt: at(4318), CodeStartedAt: at(12655), RuntimeExitedAt: at(31902), Measured: model.NodeTelemetry{
				CPUTime: &cpu, MemoryPeakBytes: &memory, RuntimeStart: &start, WarehouseTime: &warehouse, RuntimeWork: &work,
				QueryTotals: totals, Queries: queries}},
			"code that never started": {MainContainerStartedAt: at(4318), RuntimeExitedAt: at(31902), Measured: model.NodeTelemetry{
				RuntimeStart: &start, WarehouseTime: &warehouse, QueryTotals: totals, Queries: queries}},
			"no breakdown":    {MainContainerStartedAt: at(4318), Measured: model.NodeTelemetry{CPUTime: &cpu, MemoryPeakBytes: &memory}},
			"nothing of them": {JobCreatedAt: at(1610)},
		} {
			taskID := store.PlantTask(t)
			require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, &run.AttemptTelemetry{})}), name)

			require.NoError(t, store.SaveAttempt(ctx, dispatched(taskID, 0, &told), *at(32000)), name)

			want := told
			want.Measured.Queries = nil
			assert.Equal(t, &want, load(t, store, taskID, 0).Telemetry, name)
		}
	})

	t.Run("an attempt is read with the query list its end was saved with", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, &run.AttemptTelemetry{TaskReadyAt: at(0)})}))
		start, warehouse, rows, none := 5*time.Second, 12212*time.Millisecond, int64(1250000), int64(0)
		queries := []model.ListedQuery{
			{Position: 1, Kind: "SELECT", Time: 12 * time.Millisecond, Rows: &none, BeforeCodeStart: true},
			{Position: 4, Kind: "CREATE", Table: `"bench"."marts"."orders"`, SentAfter: 5337512 * time.Microsecond, Time: 12200 * time.Millisecond, Rows: &rows},
			{Position: 4, Kind: "SELECT", SentAfter: 5337512 * time.Microsecond, Failed: true},
		}
		limit := int64(512 << 20)
		telemetry := run.AttemptTelemetry{JobCreatedAt: at(1620), PodName: "orders-a", MachineName: "machine-1", MainContainerStartedAt: at(4318),
			MemoryLimitBytes: &limit,
			Measured: model.NodeTelemetry{RuntimeStart: &start, WarehouseTime: &warehouse,
				QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 3, Time: 12 * time.Millisecond}, {Kind: "CREATE", Count: 1, Time: 12200 * time.Millisecond}},
				Queries:     queries}}
		ended := dispatched(taskID, 0, &telemetry)
		ended.Status = run.AttemptFailed
		require.NoError(t, store.SaveAttempt(ctx, ended, *at(9350)))

		read, err := store.GetAttemptQueries(ctx, store.Tenant(), taskID, 0)

		require.NoError(t, err)
		telemetry.TaskReadyAt, telemetry.Measured.Queries = at(0), nil
		read.Telemetry = telemetryInUTC(read.Telemetry)
		assert.Equal(t, projection.AttemptQueries{Status: run.AttemptFailed, Telemetry: &telemetry, Queries: queries}, read)
	})

	t.Run("an attempt keeps the first query list it was saved with, when it keeps node telemetry", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, &run.AttemptTelemetry{}), dispatched(taskID, 1, nil)}))
		first := []model.ListedQuery{{Position: 1, Kind: "SELECT"}, {Position: 2, Kind: "CREATE"}}
		withQueries := func(number int32, queries ...model.ListedQuery) run.Attempt {
			return dispatched(taskID, number, &run.AttemptTelemetry{Measured: model.NodeTelemetry{Queries: queries}})
		}

		require.NoError(t, store.SaveAttempt(ctx, withQueries(0, first...), *at(9000)))
		require.NoError(t, store.SaveAttempt(ctx, load(t, store, taskID, 0), *at(9100)))
		require.NoError(t, store.SaveAttempt(ctx, withQueries(0, model.ListedQuery{Position: 9, Kind: "DROP"}), *at(9200)))
		require.NoError(t, store.SaveAttempt(ctx, withQueries(1, first...), *at(9000)))

		kept, err := store.GetAttemptQueries(ctx, store.Tenant(), taskID, 0)
		require.NoError(t, err)
		assert.Equal(t, first, kept.Queries)
		none, err := store.GetAttemptQueries(ctx, store.Tenant(), taskID, 1)
		require.NoError(t, err)
		assert.Empty(t, none.Queries, "the attempt keeps no node telemetry")
	})

	t.Run("the query lists stored before a time are deleted, the oldest first, and their attempts keep the totals", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		// A deletion goes over every tenant: with times of 2001 it finds no list but
		// the ones stored here.
		day := func(n int) time.Time { return time.Date(2001, 1, n, 0, 0, 0, 0, time.UTC) }
		ended := func(number int32, queries ...model.ListedQuery) run.Attempt {
			a := dispatched(taskID, number, &run.AttemptTelemetry{Measured: model.NodeTelemetry{
				QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 2}}, Queries: queries}})
			a.Status = run.AttemptSucceeded
			return a
		}
		list := []model.ListedQuery{{Position: 1, Kind: "SELECT"}, {Position: 2, Kind: "SELECT"}}
		var added []run.Attempt
		for number := range int32(5) {
			added = append(added, dispatched(taskID, number, &run.AttemptTelemetry{}))
		}
		require.NoError(t, store.AddAttempts(ctx, added))
		for number, storedOn := range []int{3, 1, 2, 4} {
			require.NoError(t, store.SaveAttempt(ctx, ended(int32(number), list...), day(storedOn)))
		}
		require.NoError(t, store.SaveAttempt(ctx, ended(4), day(1)))
		const has, deleted, never = "has its list", "its list was deleted", "never had a list"
		lists := func() (found []string) {
			for number := range int32(5) {
				read, err := store.GetAttemptQueries(ctx, store.Tenant(), taskID, number)
				require.NoError(t, err)
				assert.Equal(t, []model.QueryTotals{{Kind: "SELECT", Count: 2}}, read.Telemetry.Measured.QueryTotals)
				switch {
				case read.ListDeleted:
					found = append(found, deleted)
					assert.Empty(t, read.Queries)
				case len(read.Queries) == 0:
					found = append(found, never)
				default:
					found = append(found, has)
					assert.Equal(t, list, read.Queries)
				}
			}
			return found
		}
		require.Equal(t, []string{has, has, has, has, never}, lists())

		for _, pass := range []struct {
			count int64
			left  []string
		}{
			{2, []string{has, deleted, deleted, has, never}},
			{1, []string{deleted, deleted, deleted, has, never}},
			{0, []string{deleted, deleted, deleted, has, never}},
		} {
			count, err := store.DeleteStoredBefore(ctx, day(4), 2)
			require.NoError(t, err)
			assert.Equal(t, pass.count, count)
			assert.Equal(t, pass.left, lists())
		}

		require.NoError(t, store.SaveAttempt(ctx, ended(0, list...), day(5)))
		assert.Equal(t, []string{deleted, deleted, deleted, has, never}, lists(), "a deleted list does not come back")
	})

	t.Run("an attempt the tenant does not have has no query list to read", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, nil)}))

		for name, look := range map[string]struct {
			tenantID string
			taskID   uuid.UUID
			number   int32
		}{
			"another tenant": {store.Tenant() + "-other", taskID, 0},
			"another number": {store.Tenant(), taskID, 1},
			"another task":   {store.Tenant(), store.PlantTask(t), 0},
		} {
			_, err := store.GetAttemptQueries(ctx, look.tenantID, look.taskID, look.number)
			assert.ErrorIs(t, err, repository.ErrAttemptNotFound, name)
		}
	})

	t.Run("a change to a loaded attempt does not reach the store", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, &run.AttemptTelemetry{TaskReadyAt: at(0)})}))
		stored := func() run.Attempt {
			return dispatched(taskID, 0, &run.AttemptTelemetry{TaskReadyAt: at(0),
				Measured: model.NodeTelemetry{QueryTotals: []model.QueryTotals{{Kind: "SELECT", Count: 2}}}})
		}
		require.NoError(t, store.SaveAttempt(ctx, stored(), *at(2000)))

		loaded, _, err := store.LoadAttempt(ctx, taskID, 0)
		require.NoError(t, err)
		loaded.Status, loaded.Telemetry.PodName = run.AttemptRunning, "orders-a"
		loaded.Telemetry.Measured.QueryTotals[0].Count = 3

		assert.Equal(t, stored(), load(t, store, taskID, 0))
	})

	t.Run("an attempt nobody stored is not found", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, nil)}))

		for name, look := range map[string]struct {
			taskID uuid.UUID
			number int32
		}{"another number": {taskID, 1}, "another task": {store.PlantTask(t), 0}} {
			_, found, err := store.LoadAttempt(ctx, look.taskID, look.number)
			require.NoError(t, err, name)
			assert.False(t, found, name)
		}
	})

	t.Run("the failure reasons of a task are its failed attempts', in attempt order", func(t *testing.T) {
		store := newStore(t)
		taskID, other := store.PlantTask(t), store.PlantTask(t)
		failed := func(taskID uuid.UUID, number int32, reason model.FailureReason) run.Attempt {
			a := dispatched(taskID, number, nil)
			a.Status = run.AttemptFailed
			if reason != "" {
				name := string(reason)
				a.FailureReason = &name
			}
			return a
		}
		for _, a := range []run.Attempt{
			failed(taskID, 2, model.FailureReasonOOMKilled), failed(taskID, 0, model.FailureReasonExitCode),
			failed(taskID, 1, ""), dispatched(taskID, 3, nil), failed(other, 0, model.FailureReasonDeadlineExceeded),
		} {
			require.NoError(t, store.SaveAttempt(ctx, a, *at(9000)))
		}

		reasons, err := store.FailureReasons(ctx, taskID)

		require.NoError(t, err)
		assert.Equal(t, []model.FailureReason{model.FailureReasonExitCode, "", model.FailureReasonOOMKilled}, reasons)
	})

	t.Run("an attempt the store already holds cannot be added", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, nil)}))

		assert.Error(t, store.AddAttempts(ctx, []run.Attempt{dispatched(taskID, 0, nil)}))
	})
}

// timesInUTC is a with every time in UTC, so an attempt a store returned
// compares equal to the one it was given.
func timesInUTC(a run.Attempt) run.Attempt {
	a.DispatchedAt, a.QueuedAt = momentInUTC(a.DispatchedAt), momentInUTC(a.QueuedAt)
	a.StartedAt, a.FinishedAt = momentInUTC(a.StartedAt), momentInUTC(a.FinishedAt)
	a.Telemetry = telemetryInUTC(a.Telemetry)
	return a
}

func telemetryInUTC(t *run.AttemptTelemetry) *run.AttemptTelemetry {
	if t == nil {
		return nil
	}
	in := *t
	in.TaskReadyAt, in.JobCreatedAt, in.PodHasMachineAt = momentInUTC(in.TaskReadyAt), momentInUTC(in.JobCreatedAt), momentInUTC(in.PodHasMachineAt)
	in.MainContainerStartedAt = momentInUTC(in.MainContainerStartedAt)
	in.CodeStartedAt, in.RuntimeExitedAt = momentInUTC(in.CodeStartedAt), momentInUTC(in.RuntimeExitedAt)
	return &in
}

func momentInUTC(moment *time.Time) *time.Time {
	if moment == nil {
		return nil
	}
	in := moment.UTC()
	return &in
}
