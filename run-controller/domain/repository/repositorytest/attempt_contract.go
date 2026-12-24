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
)

// AttemptStore is the part of a run.TaskCollection that keeps the attempts of
// its tasks, which the suite can plant tasks in. A store is bound to an open
// transaction, so its writes work; whatever the suite stores is gone when its
// test ends.
type AttemptStore interface {
	LoadAttempt(ctx context.Context, taskID uuid.UUID, attempt int32) (run.Attempt, bool, error)
	SaveAttempt(ctx context.Context, a run.Attempt, savedAt time.Time) error
	AddAttempts(ctx context.Context, attempts []run.Attempt) error
	FailureReasons(ctx context.Context, taskID uuid.UUID) ([]model.FailureReason, error)
	// PlantTask stores a task that has no attempt and returns its id.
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
		seconds, code := 5.25, int32(1)
		class, reason, message := string(model.FailureClassTask), string(model.FailureReasonExitCode), "exit 1"
		logKey, results, cache, why := "logs/0.log", "s3://results/0.json", "miss", "no parse yet"
		saved := run.Attempt{TaskID: taskID, Number: 0, JobName: "job-renamed", Status: run.AttemptFailed,
			FailureClass: &class, FailureReason: &reason, ErrorMessage: &message,
			DispatchedAt: at(7000), QueuedAt: at(1650), StartedAt: at(4000), FinishedAt: at(9000), Timeout: time.Minute,
			ExecutionSeconds: &seconds, ExitCode: &code,
			LogS3Key: &logKey, RunResultsURI: &results, ParseCache: &cache, ParseCacheReason: &why,
			Telemetry: &run.AttemptTelemetry{TaskReadyAt: at(8000), JobCreatedAt: at(1620), PodHasMachineAt: at(2020),
				PodName: "orders-b", MachineName: "machine-1"},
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

	t.Run("a change to a loaded attempt does not reach the store", func(t *testing.T) {
		store := newStore(t)
		taskID := store.PlantTask(t)
		stored := dispatched(taskID, 0, &run.AttemptTelemetry{TaskReadyAt: at(0)})
		require.NoError(t, store.AddAttempts(ctx, []run.Attempt{stored}))

		loaded, _, err := store.LoadAttempt(ctx, taskID, 0)
		require.NoError(t, err)
		loaded.Status, loaded.Telemetry.PodName = run.AttemptRunning, "orders-a"

		assert.Equal(t, stored, load(t, store, taskID, 0))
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
	utc := func(moment *time.Time) *time.Time {
		if moment == nil {
			return nil
		}
		in := moment.UTC()
		return &in
	}
	a.DispatchedAt, a.QueuedAt = utc(a.DispatchedAt), utc(a.QueuedAt)
	a.StartedAt, a.FinishedAt = utc(a.StartedAt), utc(a.FinishedAt)
	if a.Telemetry != nil {
		telemetry := *a.Telemetry
		telemetry.TaskReadyAt = utc(telemetry.TaskReadyAt)
		telemetry.JobCreatedAt = utc(telemetry.JobCreatedAt)
		telemetry.PodHasMachineAt = utc(telemetry.PodHasMachineAt)
		a.Telemetry = &telemetry
	}
	return a
}
