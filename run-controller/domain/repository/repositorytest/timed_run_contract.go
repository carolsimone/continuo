package repositorytest

import (
	"cmp"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// TimedRunStore is a repository.TimedRunReader the suite can plant runs in. A store
// holds nothing of the tenants the suite makes up, and whatever the suite plants is
// gone when its test ends.
type TimedRunStore interface {
	repository.TimedRunReader
	// PlantRun stores r as a run of the tenant that applies operation, active when it
	// has no CompletedAt. Every run the suite plants names a release of its own.
	PlantRun(t *testing.T, tenantID string, operation model.Operation, r projection.TimedRun)
}

// RunTimedRunContract holds the implementation newStore builds to the behaviour
// every repository.TimedRunReader shares. Each test gets a store of its own from
// newStore.
func RunTimedRunContract(t *testing.T, newStore func(t *testing.T) TimedRunStore) {
	t.Helper()
	ctx := context.Background()
	at := func(ms int) *time.Time {
		moment := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
		return &moment
	}
	const hour = 3_600_000
	tenant := func() string { return "contract-" + uuid.NewString() }
	completed := func(schedule string, createdAt int, tasks ...projection.TimedTask) projection.TimedRun {
		id := uuid.New()
		return projection.TimedRun{
			RunSummary: projection.RunSummary{
				RunID: id, ScheduleName: schedule, Kind: run.KindCron, Status: run.RunStatusSucceeded,
				ReleaseID: "rel-" + id.String()[:8], CreatedAt: *at(createdAt), CompletedAt: at(createdAt + 60_000),
			},
			Tasks: tasks,
		}
	}
	list := func(t *testing.T, store TimedRunStore, tenantID, schedule string, limit int) []projection.TimedRun {
		t.Helper()
		runs, err := store.ListTimedRuns(ctx, tenantID, schedule, limit)
		require.NoError(t, err)
		for i := range runs {
			slices.SortFunc(runs[i].Tasks, func(a, b projection.TimedTask) int { return cmp.Compare(a.TableName, b.TableName) })
			runs[i] = timedInUTC(runs[i])
		}
		return runs
	}
	idsOf := func(runs []projection.TimedRun) []uuid.UUID {
		ids := make([]uuid.UUID, 0, len(runs))
		for _, r := range runs {
			ids = append(ids, r.RunID)
		}
		return ids
	}

	t.Run("a schedule's completed runs are listed newest first, up to the limit, of the tenant alone", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		oldest, newest, middle := completed("daily", 0), completed("daily", 2*hour), completed("daily", hour)
		for _, r := range []projection.TimedRun{oldest, newest, middle} {
			store.PlantRun(t, mine, model.OperationRun, r)
		}
		active := completed("daily", 3*hour)
		active.Status, active.CompletedAt = run.RunStatusRunning, nil
		store.PlantRun(t, mine, model.OperationRun, active)
		store.PlantRun(t, mine, model.OperationRun, completed("weekly", 4*hour))
		store.PlantRun(t, theirs, model.OperationRun, completed("daily", 5*hour))

		assert.Equal(t, []uuid.UUID{newest.RunID, middle.RunID, oldest.RunID}, idsOf(list(t, store, mine, "daily", 30)))
		assert.Equal(t, []uuid.UUID{newest.RunID, middle.RunID}, idsOf(list(t, store, mine, "daily", 2)))
		assert.Empty(t, list(t, store, mine, "hourly", 30), "a schedule that never ran has none")
	})

	t.Run("a run that tests or builds takes no place among the runs", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		older, newer := completed("daily", 0), completed("daily", 3*hour)
		store.PlantRun(t, tenantID, model.OperationRun, older)
		store.PlantRun(t, tenantID, model.OperationTest, completed("daily", hour))
		store.PlantRun(t, tenantID, model.OperationBuild, completed("daily", 2*hour))
		store.PlantRun(t, tenantID, model.OperationRun, newer)

		assert.Equal(t, []uuid.UUID{newer.RunID, older.RunID}, idsOf(list(t, store, tenantID, "daily", 2)))
	})

	t.Run("each run comes with its tasks, and each task with the moments of its attempts", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		split := model.NodeTelemetry{
			RuntimeStart: new(1500 * time.Millisecond), WarehouseTime: new(3 * time.Second), RuntimeWork: new(250 * time.Millisecond),
		}
		lost := stages.Moments{
			First: true, DispatchedAt: at(1500), Status: run.AttemptFailed, FailureReason: model.FailureReasonNodeLost,
			EndRecordedAt: at(4000), Telemetry: &run.AttemptTelemetry{TaskReadyAt: at(1000), JobCreatedAt: at(1600), PodHasMachineAt: at(1900)},
		}
		retried := stages.Moments{
			DispatchedAt: at(4100), Status: run.AttemptSucceeded, StartedAt: at(6000), FinishedAt: at(11_000), EndRecordedAt: at(11_300),
			Telemetry: &run.AttemptTelemetry{
				JobCreatedAt: at(4200), PodHasMachineAt: at(4300), MainContainerStartedAt: at(6010), RuntimeExitedAt: at(10_760), Measured: split,
			},
		}
		untold := stages.Moments{
			First: true, DispatchedAt: at(100), Status: run.AttemptSucceeded, StartedAt: at(2000), FinishedAt: at(5000), EndRecordedAt: at(5200),
		}
		refused := stages.Moments{First: true, Status: run.AttemptFailed, EndRecordedAt: at(50)}
		full := completed("daily", hour,
			projection.TimedTask{ProjectName: "crm", SchemaName: "sales", TableName: "accounts", NodeType: "dbt-seed", Attempts: []stages.Moments{untold}},
			projection.TimedTask{ProjectName: "crm", SchemaName: "sales", TableName: "inherited", NodeType: "dbt-model"},
			projection.TimedTask{ProjectName: "erp", SchemaName: "sales", TableName: "orders", NodeType: "dbt-model", Attempts: []stages.Moments{lost, retried}},
			projection.TimedTask{ProjectName: "erp", SchemaName: "ledger", TableName: "refused", NodeType: "python-model", Attempts: []stages.Moments{refused}},
		)
		full.Kind, full.Status, full.FailureReason = run.KindRebase, run.RunStatusFailed, run.RunFailureStalled
		empty := completed("daily", 0)
		empty.Status = run.RunStatusSkipped
		// The store also holds what an attempt used and where it ran, which the read
		// leaves out.
		withUse := retried
		withUse.Telemetry = new(*retried.Telemetry)
		withUse.Telemetry.PodName, withUse.Telemetry.Measured.CPUTime = "orders-x7k2m", new(4*time.Second)
		planted := full
		planted.Tasks = slices.Clone(full.Tasks)
		planted.Tasks[2].Attempts = []stages.Moments{lost, withUse}
		store.PlantRun(t, tenantID, model.OperationRun, planted)
		store.PlantRun(t, tenantID, model.OperationRun, empty)

		assert.Equal(t, []projection.TimedRun{full, empty}, list(t, store, tenantID, "daily", 30))
	})
}

// timedInUTC is r with every moment in UTC, so that two that are the same moment are
// equal.
func timedInUTC(r projection.TimedRun) projection.TimedRun {
	utc := func(moments ...**time.Time) {
		for _, m := range moments {
			if *m != nil {
				*m = new((*m).UTC())
			}
		}
	}
	r.CreatedAt = r.CreatedAt.UTC()
	utc(&r.CompletedAt)
	for _, task := range r.Tasks {
		for i := range task.Attempts {
			a := &task.Attempts[i]
			utc(&a.DispatchedAt, &a.StartedAt, &a.FinishedAt, &a.EndRecordedAt)
			if a.Telemetry != nil {
				k := *a.Telemetry
				utc(&k.TaskReadyAt, &k.JobCreatedAt, &k.PodHasMachineAt, &k.MainContainerStartedAt, &k.CodeStartedAt, &k.RuntimeExitedAt)
				a.Telemetry = &k
			}
		}
	}
	return r
}
