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
	// PlantRun stores r as a run of the tenant, active when it has no CompletedAt.
	// Every run the suite plants names a release of its own.
	PlantRun(t *testing.T, tenantID string, r PlantedRun)
}

// PlantedRun is a run as a store keeps it, with what ListTimedRuns chooses runs and
// tasks by.
type PlantedRun struct {
	projection.RunSummary
	Operation model.Operation
	// SourceRunID is the run that a rerun or a rebase came from; uuid.Nil on any other.
	SourceRunID uuid.UUID
	// ReleaseNotStored marks a run whose release is not stored, so nothing says which
	// schedule and type its nodes have.
	ReleaseNotStored bool
	Tasks            []PlantedTask
}

// PlantedTask is a task of a PlantedRun.
type PlantedTask struct {
	projection.TimedTask
	Status run.TaskStatus
	// Schedule is the schedule of the node in the release of the run; empty on a node
	// that has none.
	Schedule string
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
	task := func(table string, nodeType model.NodeType, schedule string, status run.TaskStatus) PlantedTask {
		return PlantedTask{
			TimedTask: projection.TimedTask{ProjectName: "erp", SchemaName: "sales", TableName: table, NodeType: string(nodeType)},
			Status:    status, Schedule: schedule,
		}
	}
	// orders is a node of the schedule daily, and outside a view of no schedule that a
	// run of daily builds again.
	orders := func(status run.TaskStatus) PlantedTask {
		return task("orders", model.NodeTypeDbtModel, "daily", status)
	}
	outside := func(status run.TaskStatus) PlantedTask { return task("outside", model.NodeTypeDbtModel, "", status) }
	const succeeded, failed = run.TaskStatusSucceeded, run.TaskStatusFailed
	// completed is a cron run of schedule with tasks, which failed when one of them did
	// not succeed.
	completed := func(schedule string, createdAt int, tasks ...PlantedTask) PlantedRun {
		id := uuid.New()
		r := PlantedRun{
			RunSummary: projection.RunSummary{
				RunID: id, ScheduleName: schedule, Kind: run.KindCron, Status: run.RunStatusSucceeded,
				ReleaseID: "rel-" + id.String()[:8], CreatedAt: *at(createdAt), CompletedAt: at(createdAt + 60_000),
			},
			Operation: model.OperationRun, Tasks: tasks,
		}
		if slices.ContainsFunc(tasks, func(t PlantedTask) bool { return t.Status != succeeded }) {
			r.Status = run.RunStatusFailed
		}
		return r
	}
	// from is r as the run of the given kind that came from source.
	from := func(source PlantedRun, kind run.Kind, r PlantedRun) PlantedRun {
		r.Kind, r.SourceRunID = kind, source.RunID
		return r
	}
	plant := func(t *testing.T, store TimedRunStore, tenantID string, runs ...PlantedRun) {
		t.Helper()
		for _, r := range runs {
			store.PlantRun(t, tenantID, r)
		}
	}
	list := func(t *testing.T, store TimedRunStore, tenantID, schedule string, limit int) []projection.TimedRun {
		t.Helper()
		runs, err := store.ListTimedRuns(ctx, tenantID, schedule, limit)
		require.NoError(t, err)
		for i := range runs {
			runs[i] = inOneForm(runs[i])
		}
		return runs
	}
	// idsOf are the runs of each time the schedule got to its end, the oldest run first.
	idsOf := func(ends []projection.TimedRun) [][]uuid.UUID {
		ids := make([][]uuid.UUID, 0, len(ends))
		for _, end := range ends {
			var runs []uuid.UUID
			for _, r := range append(slices.Clone(end.Earlier), end) {
				runs = append(runs, r.RunID)
			}
			ids = append(ids, runs)
		}
		return ids
	}
	each := func(ends ...[]PlantedRun) [][]uuid.UUID {
		ids := make([][]uuid.UUID, 0, len(ends))
		for _, end := range ends {
			var runs []uuid.UUID
			for _, r := range end {
				runs = append(runs, r.RunID)
			}
			ids = append(ids, runs)
		}
		return ids
	}
	type end = []PlantedRun

	t.Run("a schedule's completed runs are listed newest first, up to the limit, of the tenant alone", func(t *testing.T) {
		store, mine, theirs := newStore(t), tenant(), tenant()
		oldest, newest, middle := completed("daily", 0, orders(succeeded)), completed("daily", 2*hour, orders(succeeded)), completed("daily", hour, orders(succeeded))
		plant(t, store, mine, oldest, newest, middle)
		active := completed("daily", 3*hour, orders(succeeded))
		active.Status, active.CompletedAt = run.RunStatusRunning, nil
		plant(t, store, mine, active, completed("weekly", 4*hour, task("orders", model.NodeTypeDbtModel, "weekly", succeeded)))
		plant(t, store, theirs, completed("daily", 5*hour, orders(succeeded)))

		assert.Equal(t, each(end{newest}, end{middle}, end{oldest}), idsOf(list(t, store, mine, "daily", 30)))
		assert.Equal(t, each(end{newest}, end{middle}), idsOf(list(t, store, mine, "daily", 2)))
		assert.Empty(t, list(t, store, mine, "hourly", 30), "a schedule that never ran has none")
	})

	t.Run("of two runs of the same moment, the one with the lower id is first", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		one, other := completed("daily", 0, orders(succeeded)), completed("daily", 0, orders(succeeded))
		plant(t, store, tenantID, one, other)
		if one.RunID.String() > other.RunID.String() {
			one, other = other, one
		}

		assert.Equal(t, each(end{one}, end{other}), idsOf(list(t, store, tenantID, "daily", 30)))
		assert.Equal(t, each(end{one}), idsOf(list(t, store, tenantID, "daily", 1)))
	})

	t.Run("a run that tests or builds takes no place among the runs", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		older, newer := completed("daily", 0, orders(succeeded)), completed("daily", 3*hour, orders(succeeded))
		tests, builds := completed("daily", hour, orders(succeeded)), completed("daily", 2*hour, orders(succeeded))
		tests.Operation, builds.Operation = model.OperationTest, model.OperationBuild
		plant(t, store, tenantID, older, tests, builds, newer)

		assert.Equal(t, each(end{newer}, end{older}), idsOf(list(t, store, tenantID, "daily", 2)))
	})

	t.Run("a run comes with the tasks that count for the schedule, and with no other", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		tasksOf := func(r projection.TimedRun) []string {
			var tables []string
			for _, t := range r.Tasks {
				tables = append(tables, t.TableName)
			}
			return tables
		}
		first := completed("daily", 0,
			task("node", model.NodeTypePythonNode, "daily", succeeded),
			task("own_view_built_again", model.NodeTypeDbtModel, "daily", succeeded),
			task("seed_of_no_schedule", model.NodeTypeDbtSeed, "", succeeded),
			task("view_of_another_schedule", model.NodeTypeDbtModel, "hourly", succeeded),
			task("view_of_no_schedule", model.NodeTypeDbtModel, "", succeeded),
			orders(failed),
		)
		// A rerun carries over what succeeded, the views outside the schedule included.
		rerun := from(first, run.KindRerun, completed("daily", hour, append(slices.Clone(first.Tasks[:5]), orders(succeeded))...))
		plant(t, store, tenantID, first, rerun)

		got := list(t, store, tenantID, "daily", 30)

		require.Len(t, got, 1)
		counted := []string{"node", "orders", "own_view_built_again", "seed_of_no_schedule"}
		assert.Equal(t, counted, tasksOf(got[0]))
		require.Len(t, got[0].Earlier, 1)
		assert.Equal(t, counted, tasksOf(got[0].Earlier[0]))
	})

	t.Run("every task of a run whose release is not stored counts, as nothing says which schedule its node has", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		unknown := completed("daily", 0, task("orders", "", "", succeeded), task("view", "", "", succeeded))
		unknown.ReleaseNotStored = true
		alsoUnknown := completed("daily", hour, task("orders", "", "", succeeded), task("view", "", "", failed))
		alsoUnknown.ReleaseNotStored = true
		plant(t, store, tenantID, unknown, alsoUnknown)

		got := list(t, store, tenantID, "daily", 30)

		require.Equal(t, each(end{unknown}), idsOf(got), "a task that counts failed in the newer one")
		assert.Len(t, got[0].Tasks, 2)
	})

	t.Run("a failed run and the reruns and rebases that took the schedule to its end are one", func(t *testing.T) {
		for _, kind := range []run.Kind{run.KindRerun, run.KindRebase} {
			store, tenantID := newStore(t), tenant()
			first := completed("daily", 0, orders(failed))
			second := from(first, kind, completed("daily", hour, orders(failed)))
			third := from(second, kind, completed("daily", 2*hour, orders(succeeded)))
			plant(t, store, tenantID, first, second, third)

			assert.Equal(t, each(end{first, second, third}), idsOf(list(t, store, tenantID, "daily", 30)), kind)
		}
	})

	t.Run("a cancelled run is continued like a failed one", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		cancelled := completed("daily", 0, orders(run.TaskStatusCancelled))
		cancelled.Status = run.RunStatusCancelled
		rerun := from(cancelled, run.KindRerun, completed("daily", hour, orders(succeeded)))
		plant(t, store, tenantID, cancelled, rerun)

		assert.Equal(t, each(end{cancelled, rerun}), idsOf(list(t, store, tenantID, "daily", 30)))
	})

	t.Run("of two reruns of one failed run, the one that failed is left out", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		first := completed("daily", 0, orders(failed))
		unused := from(first, run.KindRerun, completed("daily", hour, orders(failed)))
		last := from(first, run.KindRerun, completed("daily", 2*hour, orders(succeeded)))
		plant(t, store, tenantID, first, unused, last)

		assert.Equal(t, each(end{first, last}), idsOf(list(t, store, tenantID, "daily", 30)))
	})

	t.Run("of two reruns of one failed run that both got to the end, each has the failed run with its tasks", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		first := completed("daily", 0, orders(failed))
		second := from(first, run.KindRerun, completed("daily", hour, orders(succeeded)))
		third := from(first, run.KindRerun, completed("daily", 2*hour, orders(succeeded)))
		plant(t, store, tenantID, first, second, third)

		got := list(t, store, tenantID, "daily", 30)

		require.Equal(t, each(end{first, third}, end{first, second}), idsOf(got))
		for _, end := range got {
			assert.Len(t, end.Tasks, 1)
			assert.Len(t, end.Earlier[0].Tasks, 1)
		}
	})

	t.Run("a run that came from one no longer stored stands alone", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		rerun := from(completed("daily", 0), run.KindRerun, completed("daily", hour, orders(succeeded)))
		plant(t, store, tenantID, rerun)

		assert.Equal(t, each(end{rerun}), idsOf(list(t, store, tenantID, "daily", 30)))
	})

	t.Run("a run in which only a view outside the schedule failed is there, and what continues it is not", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		first := completed("daily", 0, orders(succeeded), outside(failed))
		again := from(first, run.KindRerun, completed("daily", hour, orders(succeeded), outside(failed)))
		// A rebase can execute nodes of the schedule again, and the rerun of it finishes them.
		rebase := from(again, run.KindRebase, completed("daily", 2*hour, orders(failed), outside(succeeded)))
		last := from(rebase, run.KindRerun, completed("daily", 3*hour, orders(succeeded), outside(succeeded)))
		plant(t, store, tenantID, first, again, rebase, last)

		assert.Equal(t, each(end{first}), idsOf(list(t, store, tenantID, "daily", 30)))
	})

	t.Run("a run with no task that counts is not there", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		plant(t, store, tenantID, completed("daily", 0), completed("daily", hour, outside(succeeded)))

		assert.Empty(t, list(t, store, tenantID, "daily", 30))
	})

	t.Run("failed runs take no place in the limit", func(t *testing.T) {
		store, tenantID := newStore(t), tenant()
		older := completed("daily", 0, orders(succeeded))
		failedFirst := completed("daily", hour, orders(failed))
		rerun := from(failedFirst, run.KindRerun, completed("daily", 2*hour, orders(succeeded)))
		plant(t, store, tenantID, older, failedFirst, rerun,
			completed("daily", 3*hour, orders(failed)), completed("daily", 4*hour, orders(failed)), completed("daily", 5*hour, orders(run.TaskStatusSkipped)))

		assert.Equal(t, each(end{failedFirst, rerun}, end{older}), idsOf(list(t, store, tenantID, "daily", 2)))
		assert.Equal(t, each(end{failedFirst, rerun}), idsOf(list(t, store, tenantID, "daily", 1)))
	})

	t.Run("each run comes with the moments of the attempts of its tasks", func(t *testing.T) {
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
		of := func(t PlantedTask, attempts ...stages.Moments) PlantedTask {
			t.Attempts = attempts
			return t
		}
		first := completed("daily", 0,
			of(task("accounts", model.NodeTypeDbtSeed, "", succeeded), untold),
			of(task("ledger", model.NodeTypePythonNode, "daily", failed), refused),
			task("never_started", model.NodeTypeDbtModel, "daily", run.TaskStatusSkipped),
		)
		first.FailureReason = run.RunFailureStalled
		// The store also holds what an attempt used and where it ran, which the read
		// leaves out.
		withUse := retried
		withUse.Telemetry = new(*retried.Telemetry)
		withUse.Telemetry.PodName, withUse.Telemetry.Measured.CPUTime = "orders-x7k2m", new(4*time.Second)
		rebase := from(first, run.KindRebase, completed("daily", hour,
			task("accounts", model.NodeTypeDbtSeed, "", succeeded),
			of(task("ledger", model.NodeTypePythonNode, "daily", succeeded), untold),
			of(task("never_started", model.NodeTypeDbtModel, "daily", succeeded), lost, withUse),
		))
		plant(t, store, tenantID, first, rebase)

		timed := func(table string, nodeType model.NodeType, attempts ...stages.Moments) projection.TimedTask {
			return projection.TimedTask{ProjectName: "erp", SchemaName: "sales", TableName: table, NodeType: string(nodeType), Attempts: attempts}
		}
		assert.Equal(t, []projection.TimedRun{{
			RunSummary: rebase.RunSummary,
			Tasks: []projection.TimedTask{
				timed("accounts", model.NodeTypeDbtSeed),
				timed("ledger", model.NodeTypePythonNode, untold),
				timed("never_started", model.NodeTypeDbtModel, lost, retried),
			},
			Earlier: []projection.TimedRun{{
				RunSummary: first.RunSummary,
				Tasks: []projection.TimedTask{
					timed("accounts", model.NodeTypeDbtSeed, untold),
					timed("ledger", model.NodeTypePythonNode, refused),
					timed("never_started", model.NodeTypeDbtModel),
				},
			}},
		}}, list(t, store, tenantID, "daily", 30))
	})
}

// inOneForm is r and its earlier runs with their tasks in the order of their tables and
// every moment in UTC, so that two that hold the same are equal.
func inOneForm(r projection.TimedRun) projection.TimedRun {
	slices.SortFunc(r.Tasks, func(a, b projection.TimedTask) int { return cmp.Compare(a.TableName, b.TableName) })
	for i := range r.Earlier {
		r.Earlier[i] = inOneForm(r.Earlier[i])
	}
	return timedInUTC(r)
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
