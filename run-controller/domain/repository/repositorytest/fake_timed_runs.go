package repositorytest

import (
	"bytes"
	"cmp"
	"context"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// FakeTimedRuns keeps the runs of schedules in memory and lists the times a schedule got
// to its end, with the moments of the attempts. Its zero value holds no run.
// RunTimedRunContract holds it to the Postgres adapter.
type FakeTimedRuns struct {
	rows []plantedTimedRun
}

type plantedTimedRun struct {
	tenantID string
	PlantedRun
}

var _ TimedRunStore = (*FakeTimedRuns)(nil)

// PlantRun stores r as a run of the tenant.
func (f *FakeTimedRuns) PlantRun(_ *testing.T, tenantID string, r PlantedRun) {
	r.Tasks = slices.Clone(r.Tasks)
	for i, task := range r.Tasks {
		r.Tasks[i].Attempts = slices.Clone(task.Attempts)
		for n, a := range task.Attempts {
			r.Tasks[i].Attempts[n].Telemetry = momentsAndSplit(a)
		}
	}
	f.rows = append(f.rows, plantedTimedRun{tenantID: tenantID, PlantedRun: r})
}

// momentsAndSplit is what a timed run holds of the node telemetry of a: its moments
// and the split of the runtime.
func momentsAndSplit(a stages.Moments) *run.AttemptTelemetry {
	if a.Telemetry == nil {
		return nil
	}
	k := a.Telemetry
	return &run.AttemptTelemetry{
		TaskReadyAt: k.TaskReadyAt, JobCreatedAt: k.JobCreatedAt, PodHasMachineAt: k.PodHasMachineAt,
		MainContainerStartedAt: k.MainContainerStartedAt, RuntimeExitedAt: k.RuntimeExitedAt,
		Measured: model.NodeTelemetry{
			RuntimeStart: k.Measured.RuntimeStart, WarehouseTime: k.Measured.WarehouseTime, RuntimeWork: k.Measured.RuntimeWork,
		},
	}
}

// ListTimedRuns returns the last limit times the tenant's schedule got to its end, the
// newest first.
func (f *FakeTimedRuns) ListTimedRuns(_ context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	stored := map[uuid.UUID]plantedTimedRun{}
	for _, row := range f.rows {
		if row.tenantID == tenantID && row.ScheduleName == scheduleName && row.Operation == model.OperationRun && row.CompletedAt != nil {
			stored[row.RunID] = row
		}
	}
	var ends []projection.TimedRun
	for _, row := range stored {
		var earlier []plantedTimedRun
		for source, ok := stored[row.SourceRunID]; ok; source, ok = stored[source.SourceRunID] {
			earlier = append([]plantedTimedRun{source}, earlier...)
		}
		if !row.gotToTheEnd() || slices.ContainsFunc(earlier, plantedTimedRun.gotToTheEnd) {
			continue
		}
		end := row.timed()
		for _, r := range earlier {
			end.Earlier = append(end.Earlier, r.timed())
		}
		ends = append(ends, end)
	}
	slices.SortFunc(ends, func(a, b projection.TimedRun) int {
		return cmp.Or(b.CreatedAt.Compare(a.CreatedAt), bytes.Compare(a.RunID[:], b.RunID[:]))
	})
	return ends[:min(limit, len(ends))], nil
}

// counted are the tasks of r that count for its schedule.
func (r plantedTimedRun) counted() []PlantedTask {
	var tasks []PlantedTask
	for _, t := range r.Tasks {
		if r.ReleaseNotStored || t.Schedule == r.ScheduleName || t.NodeType == string(model.NodeTypeDbtSeed) {
			tasks = append(tasks, t)
		}
	}
	return tasks
}

// gotToTheEnd says whether the schedule got to its end in r.
func (r plantedTimedRun) gotToTheEnd() bool {
	tasks := r.counted()
	return len(tasks) > 0 && !slices.ContainsFunc(tasks, func(t PlantedTask) bool { return t.Status != run.TaskStatusSucceeded })
}

func (r plantedTimedRun) timed() projection.TimedRun {
	out := projection.TimedRun{RunSummary: r.RunSummary}
	for _, t := range r.counted() {
		out.Tasks = append(out.Tasks, t.TimedTask)
	}
	return out
}
