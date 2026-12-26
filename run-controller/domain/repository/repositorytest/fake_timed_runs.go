package repositorytest

import (
	"context"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// FakeTimedRuns keeps the runs of schedules in memory and lists them with the moments
// of their attempts. Its zero value holds no run. RunTimedRunContract holds it to the
// Postgres adapter.
type FakeTimedRuns struct {
	rows []plantedTimedRun
}

type plantedTimedRun struct {
	tenantID  string
	operation model.Operation
	run       projection.TimedRun
}

var _ TimedRunStore = (*FakeTimedRuns)(nil)

// PlantRun stores r as a run of the tenant that applies operation.
func (f *FakeTimedRuns) PlantRun(_ *testing.T, tenantID string, operation model.Operation, r projection.TimedRun) {
	r.Tasks = slices.Clone(r.Tasks)
	for i, task := range r.Tasks {
		r.Tasks[i].Attempts = slices.Clone(task.Attempts)
		for n, a := range task.Attempts {
			r.Tasks[i].Attempts[n].Telemetry = momentsAndSplit(a)
		}
	}
	f.rows = append(f.rows, plantedTimedRun{tenantID: tenantID, operation: operation, run: r})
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

// ListTimedRuns returns the newest limit completed runs of the tenant's schedule that
// run its nodes, newest first.
func (f *FakeTimedRuns) ListTimedRuns(_ context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error) {
	var runs []projection.TimedRun
	for _, row := range f.rows {
		if row.tenantID == tenantID && row.run.ScheduleName == scheduleName && row.operation == model.OperationRun && row.run.CompletedAt != nil {
			runs = append(runs, row.run)
		}
	}
	slices.SortFunc(runs, func(a, b projection.TimedRun) int { return b.CreatedAt.Compare(a.CreatedAt) })
	return runs[:min(limit, len(runs))], nil
}
