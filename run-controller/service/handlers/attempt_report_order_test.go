package handlers_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/events"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// stoppedClock is a clock that always reads the same time.
type stoppedClock time.Time

func (c stoppedClock) Now() time.Time { return time.Time(c) }

// ordersOf returns every order of the numbers 0 to n-1.
func ordersOf(n int) [][]int {
	if n == 0 {
		return [][]int{nil}
	}
	var out [][]int
	for _, order := range ordersOf(n - 1) {
		for i := range n {
			out = append(out, slices.Insert(slices.Clone(order), i, n-1))
		}
	}
	return out
}

// Each report of an attempt carries everything known of it so far, and the
// reports can arrive in any order. Whatever the order, after each one the
// attempt keeps every moment of the latest report that arrived, so its stages are
// that report's.
func TestAttemptReport_TheReportsOfAnAttemptGiveTheSameStagesInAnyOrder(t *testing.T) {
	ready := time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)
	after := func(ms int) *time.Time {
		at := ready.Add(time.Duration(ms) * time.Millisecond)
		return &at
	}
	now := after(9350)
	pod, machine := "orders-x7k2m", "machine-1"
	queued := run.AttemptReport{Status: run.AttemptQueued, QueuedAt: after(1510)}
	created := queued
	created.JobCreatedAt = after(1620)
	placed := created
	placed.PodHasMachineAt, placed.PodName, placed.MachineName = after(2020), &pod, &machine
	running := placed
	running.Status, running.StartedAt = run.AttemptRunning, after(4000)
	succeeded := running
	succeeded.Status, succeeded.FinishedAt = run.AttemptSucceeded, after(9000)
	reports := []run.AttemptReport{queued, created, placed, running, succeeded}

	stage := func(name model.AttemptStage, state model.AttemptStageState, ms int) stages.Stage {
		return stages.Stage{Name: name, State: state, Length: time.Duration(ms) * time.Millisecond}
	}
	leaseWait := stage(model.AttemptStageContinuoLeaseWait, model.AttemptStageStateEnded, 1500)
	wait := stage(model.AttemptStageContinuoWait, model.AttemptStageStateEnded, 120)
	kubernetesWait := stage(model.AttemptStageKubernetesWait, model.AttemptStageStateEnded, 400)
	kubernetesStart := stage(model.AttemptStageKubernetesStart, model.AttemptStageStateEnded, 1980)
	want := [][]stages.Stage{
		{leaseWait, stage(model.AttemptStageContinuoWait, model.AttemptStageStateCurrent, 7850)},
		{leaseWait, wait, stage(model.AttemptStageKubernetesWait, model.AttemptStageStateCurrent, 7730)},
		{leaseWait, wait, kubernetesWait, stage(model.AttemptStageKubernetesStart, model.AttemptStageStateCurrent, 7330)},
		{leaseWait, wait, kubernetesWait, kubernetesStart, stage(model.AttemptStageRuntime, model.AttemptStageStateCurrent, 5350)},
		{leaseWait, wait, kubernetesWait, kubernetesStart, stage(model.AttemptStageRuntime, model.AttemptStageStateEnded, 5000),
			stage(model.AttemptStageContinuoEnd, model.AttemptStageStateEnded, 350)},
	}

	for _, order := range ordersOf(len(reports)) {
		runID, taskID := uuid.New(), uuid.New()
		tasks := &fakeTaskStatusTaskCollection{prevExists: true, prevStatus: run.TaskStatusDispatched, updateAffected: 1}
		tasks.Plant(run.Attempt{TaskID: taskID, Status: run.AttemptDispatched, DispatchedAt: after(1500),
			Telemetry: &run.AttemptTelemetry{TaskReadyAt: after(0)}})
		u := newTaskStatusHandlerUoW(&fakeTaskStatusRunRepo{stored: newRunningTaskStatusRun(runID, "daily", 2, 0)}, &fakeTaskStatusOutboxPub{}, tasks)
		u.SetClock(stoppedClock(*now))

		for i := range order {
			evt := events.AttemptReported{TenantID: pkgevents.DefaultTenantID, RunID: runID, Report: reports[order[i]]}
			evt.Report.TaskID = taskID
			require.NoError(t, newAttemptReportHandler().Handle(context.Background(), u, evt, uuid.New()))

			a, found := tasks.Attempt(taskID, 0)
			require.True(t, found)
			m := stages.Moments{First: true, DispatchedAt: a.DispatchedAt, Telemetry: a.Telemetry, StartedAt: a.StartedAt, FinishedAt: a.FinishedAt}
			if a.Status.IsFinal() {
				m.Ended, m.EndRecordedAt = true, now
			}
			list, whole := stages.Of(m, *now)
			arrived := order[:i+1]
			latest := slices.Max(arrived)
			require.Equal(t, want[latest], list, "after the reports %v", arrived)
			require.Equal(t, 9350*time.Millisecond, whole, "after the reports %v", arrived)
			if latest >= 2 {
				require.Equal(t, [2]string{pod, machine}, [2]string{a.Telemetry.PodName, a.Telemetry.MachineName}, "after the reports %v", arrived)
			}
		}
	}
}
