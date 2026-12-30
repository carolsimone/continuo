package stages_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
	"github.com/carolsimone/continuo/run-controller/domain/stages"
)

// nine is 09:00, when the task of every attempt below is ready.
var nine = time.Date(2026, 12, 24, 9, 0, 0, 0, time.UTC)

// at is the moment ms milliseconds after nine.
func at(ms int) *time.Time {
	t := nine.Add(time.Duration(ms) * time.Millisecond)
	return &t
}

// show writes each stage as "<name> <length>", "<name> <length> so far" for the
// current one and "<name> ?" for an unknown one, and then the whole time.
func show(list []stages.Stage, whole time.Duration) []string {
	out := make([]string, 0, len(list)+1)
	for _, s := range list {
		switch s.State {
		case model.AttemptStageStateEnded:
			out = append(out, fmt.Sprintf("%s %s", s.Name, s.Length))
		case model.AttemptStageStateCurrent:
			out = append(out, fmt.Sprintf("%s %s so far", s.Name, s.Length))
		case model.AttemptStageStateUnknown:
			out = append(out, fmt.Sprintf("%s ?", s.Name))
		default:
			out = append(out, fmt.Sprintf("%s in the state %q", s.Name, s.State))
		}
	}
	return append(out, "whole "+whole.String())
}

// ended is a first attempt that waited 1.5 s for its node's lease and succeeded:
// every moment of it is known.
func ended() stages.Moments {
	return stages.Moments{
		First:        true,
		DispatchedAt: at(1500),
		Telemetry: &run.AttemptTelemetry{
			TaskReadyAt: at(0), JobCreatedAt: at(1620), PodHasMachineAt: at(2020),
			PodName: "orders-x7k2m", MachineName: "machine-1",
		},
		StartedAt: at(4000), FinishedAt: at(9000),
		Status: run.AttemptSucceeded, EndRecordedAt: at(9350),
	}
}

func TestOf_EachStageIsTheTimeBetweenTwoMoments(t *testing.T) {
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s",
		"continuo_wait 120ms",
		"kubernetes_wait 400ms",
		"kubernetes_start 1.98s",
		"runtime 5s",
		"continuo_end 350ms",
		"whole 9.35s",
	}, show(stages.Of(ended(), nine)))
}

// measured is ended with what its pod told: its main container started at 4.318 s
// and its runtime exited at 9.102 s, and that time splits into 800 ms of runtime
// start, 3 s of queries, 200 ms of them before the node's code started, and 984 ms
// of runtime work.
func measured() stages.Moments {
	m := ended()
	m.Telemetry.MainContainerStartedAt = at(4318)
	m.Telemetry.CodeStartedAt = at(5318)
	m.Telemetry.RuntimeExitedAt = at(9102)
	m.Telemetry.Measured = model.NodeTelemetry{
		RuntimeStart: length(800), WarehouseTime: length(3000), RuntimeWork: length(984),
	}
	return m
}

// length is ms milliseconds.
func length(ms int) *time.Duration {
	d := time.Duration(ms) * time.Millisecond
	return &d
}

func TestOf_TheSplitOfTheRuntimeTakesItsPlace(t *testing.T) {
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s",
		"continuo_wait 120ms",
		"kubernetes_wait 400ms",
		"kubernetes_start 2.298s",
		"runtime_start 800ms",
		"warehouse_time 3s",
		"runtime_work 984ms",
		"continuo_end 248ms",
		"whole 9.35s",
	}, show(stages.Of(measured(), *at(60000))))
}

// waits are the stages of every measured attempt until its main container
// started.
var waits = []string{"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 2.298s"}

func TestOf_AnAttemptWhoseCodeNeverStartedHasNoRuntimeWork(t *testing.T) {
	m := measured()
	m.Status, m.FailureReason = run.AttemptFailed, model.FailureReasonExitCode
	m.Telemetry.CodeStartedAt = nil
	m.Telemetry.Measured = model.NodeTelemetry{RuntimeStart: length(1784), WarehouseTime: length(3000)}

	assert.Equal(t, append(slices.Clone(waits),
		"runtime_start 1.784s", "warehouse_time 3s", "continuo_end 248ms", "whole 9.35s",
	), show(stages.Of(m, *at(60000))))
}

// A container that is killed tells nothing of its last moments: the split stops
// with the last thing the pod told, and Kubernetes tells the end, here at 9 s.
func TestOf_WhatTheSplitDoesNotCoverIsTheRuntimesOwnTime(t *testing.T) {
	killed := func(split model.NodeTelemetry) stages.Moments {
		m := measured()
		m.Status, m.FailureReason = run.AttemptFailed, model.FailureReasonOOMKilled
		m.Telemetry.RuntimeExitedAt, m.Telemetry.Measured = nil, split
		return m
	}
	started := killed(model.NodeTelemetry{RuntimeStart: length(800), WarehouseTime: length(2500), RuntimeWork: length(200)})
	starting := killed(model.NodeTelemetry{RuntimeStart: length(700), WarehouseTime: length(2500)})

	for name, tc := range map[string]struct {
		m    stages.Moments
		want []string
	}{
		"its code had started": {started, []string{
			"runtime_start 800ms", "warehouse_time 2.5s", "runtime_work 1.382s", "continuo_end 350ms", "whole 9.35s",
		}},
		"its code had not started": {starting, []string{
			"runtime_start 2.182s", "warehouse_time 2.5s", "continuo_end 350ms", "whole 9.35s",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, append(slices.Clone(waits), tc.want...), show(stages.Of(tc.m, *at(60000))))
		})
	}
}

// When nobody saw the end, the split says how the time went until the pod's last
// words, not after them: only a runtime start that was over by then is known.
func TestOf_AnEndNobodySawLeavesTheStagesAfterTheSplitUnknown(t *testing.T) {
	lost := measured()
	lost.Status, lost.FailureReason, lost.FinishedAt = run.AttemptFailed, model.FailureReasonNodeLost, nil
	lost.Telemetry.RuntimeExitedAt = nil
	assert.Equal(t, append(slices.Clone(waits),
		"runtime_start 800ms", "warehouse_time ?", "runtime_work ?", "continuo_end ?", "whole 9.35s",
	), show(stages.Of(lost, *at(60000))))

	lost.Telemetry.CodeStartedAt = nil
	lost.Telemetry.Measured = model.NodeTelemetry{RuntimeStart: length(700), WarehouseTime: length(2500)}
	assert.Equal(t, append(slices.Clone(waits),
		"runtime_start ?", "warehouse_time ?", "runtime_work ?", "continuo_end ?", "whole 9.35s",
	), show(stages.Of(lost, *at(60000))), "its code can have started after the pod's last words")
}

// The numbers come from the pod, where the node's own code can write them, and
// the end can come from Kubernetes, in whole seconds.
func TestOf_ASplitThatDoesNotFitTheMoments(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*stages.Moments)
		want   []string
	}{
		"more queries than time never make the attempt longer": {
			change: func(m *stages.Moments) { m.Telemetry.Measured.WarehouseTime = length(3600_000) },
			want: []string{
				"runtime_start 800ms", "warehouse_time 4.232s", "runtime_work 0s", "continuo_end 0s", "whole 9.35s",
			},
		},
		"an end in whole seconds never cuts the split short": {
			change: func(m *stages.Moments) { m.Telemetry.RuntimeExitedAt = nil },
			want: []string{
				"runtime_start 800ms", "warehouse_time 3s", "runtime_work 984ms", "continuo_end 248ms", "whole 9.35s",
			},
		},
		"nor when the code never started": {
			change: func(m *stages.Moments) {
				m.Telemetry.RuntimeExitedAt, m.Telemetry.Measured.RuntimeWork = nil, nil
				m.Telemetry.Measured.RuntimeStart = length(1784)
			},
			want: []string{"runtime_start 1.784s", "warehouse_time 3s", "continuo_end 248ms", "whole 9.35s"},
		},
		"more queries than time, and the code never started": {
			change: func(m *stages.Moments) {
				m.Telemetry.Measured.RuntimeWork, m.Telemetry.Measured.WarehouseTime = nil, length(3600_000)
			},
			want: []string{"runtime_start 0s", "warehouse_time 5.032s", "continuo_end 0s", "whole 9.35s"},
		},
		"the recorded end is not known": {
			change: func(m *stages.Moments) {
				m.Telemetry.Measured.WarehouseTime, m.EndRecordedAt = length(3600_000), nil
			},
			want: []string{"runtime_start 800ms", "warehouse_time 3.984s", "runtime_work 0s", "continuo_end ?", "whole 9.102s"},
		},
		"the end was recorded before it happened": {
			change: func(m *stages.Moments) {
				m.Telemetry.Measured.WarehouseTime, m.EndRecordedAt = length(3600_000), at(9000)
			},
			want: []string{"runtime_start 800ms", "warehouse_time 3.882s", "runtime_work 0s", "continuo_end 0s", "whole 9s"},
		},
		"the pod's clock puts the exit after the recorded end": {
			change: func(m *stages.Moments) { m.Telemetry.RuntimeExitedAt = at(12000) },
			want: []string{
				"runtime_start 800ms", "warehouse_time 3s", "runtime_work 1.232s", "continuo_end 0s", "whole 9.35s",
			},
		},
		"the pod's clock puts the exit after the recorded end, and the code never started": {
			change: func(m *stages.Moments) {
				m.Telemetry.RuntimeExitedAt, m.Telemetry.Measured.RuntimeWork = at(12000), nil
				m.Telemetry.Measured.RuntimeStart = length(1784)
			},
			want: []string{"runtime_start 2.032s", "warehouse_time 3s", "continuo_end 0s", "whole 9.35s"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := measured()
			tc.change(&m)
			assert.Equal(t, append(slices.Clone(waits), tc.want...), show(stages.Of(m, *at(60000))))
		})
	}
}

// run-controller stamps the first moment of an attempt and its end itself. Every
// moment between them is told by others: by the worker, by Kubernetes, and by the
// pod, where the node's own code can write it.
func TestOf_AMomentToldAfterTheEndNeverMakesTheAttemptLonger(t *testing.T) {
	tomorrow := at(24 * 3600_000)
	attempts := map[string]struct {
		m     func() stages.Moments
		whole time.Duration
	}{
		"split": {measured, 9350 * time.Millisecond},
		"not split": {func() stages.Moments {
			m := measured()
			m.Telemetry.Measured = model.NodeTelemetry{}
			return m
		}, 9350 * time.Millisecond},
		"still running": {func() stages.Moments {
			m := measured()
			m.Telemetry.Measured, m.Status, m.EndRecordedAt = model.NodeTelemetry{}, run.AttemptRunning, nil
			return m
		}, 10 * time.Second},
	}
	for moment, tell := range map[string]func(*stages.Moments){
		"the Job's creation":             func(m *stages.Moments) { m.Telemetry.JobCreatedAt = tomorrow },
		"the pod's machine":              func(m *stages.Moments) { m.Telemetry.PodHasMachineAt = tomorrow },
		"the container's start, the pod": func(m *stages.Moments) { m.Telemetry.MainContainerStartedAt = tomorrow },
		"the runtime's exit, the pod":    func(m *stages.Moments) { m.Telemetry.RuntimeExitedAt = tomorrow },
		"the container's start, Kubernetes": func(m *stages.Moments) {
			m.Telemetry.MainContainerStartedAt, m.Telemetry.RuntimeExitedAt = nil, nil
			m.StartedAt, m.FinishedAt = tomorrow, tomorrow
		},
		"the container's end, Kubernetes": func(m *stages.Moments) {
			m.Telemetry.RuntimeExitedAt, m.FinishedAt = nil, tomorrow
		},
	} {
		for name, attempt := range attempts {
			t.Run(moment+", "+name, func(t *testing.T) {
				m := attempt.m()
				tell(&m)

				list, whole := stages.Of(m, *at(10000))

				assert.Equal(t, attempt.whole, whole)
				var sum time.Duration
				for _, s := range list {
					assert.NotEqual(t, model.AttemptStageStateUnknown, s.State, "%s", s.Name)
					assert.GreaterOrEqual(t, s.Length, time.Duration(0), "%s", s.Name)
					sum += s.Length
				}
				assert.Equal(t, whole, sum, "the stages add up to the whole time")
			})
		}
	}
}

func TestOf_ASplitWithNoStartOfTheMainContainerGivesNoLengths(t *testing.T) {
	noStart := func() stages.Moments {
		m := measured()
		m.StartedAt, m.FinishedAt, m.Telemetry.MainContainerStartedAt = nil, nil, nil
		return m
	}
	before := []string{"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start ?"}
	assert.Equal(t, append(slices.Clone(before),
		"runtime_start ?", "warehouse_time ?", "runtime_work ?", "continuo_end 248ms", "whole 9.35s",
	), show(stages.Of(noStart(), *at(60000))))

	notStarted := noStart()
	notStarted.Telemetry.Measured.RuntimeWork = nil
	assert.Equal(t, append(slices.Clone(before),
		"runtime_start ?", "warehouse_time ?", "continuo_end 248ms", "whole 9.35s",
	), show(stages.Of(notStarted, *at(60000))), "its code never started")
}

func TestOf_WithoutTheSplitTheRuntimeIsOneStageOnThePodsOwnMoments(t *testing.T) {
	noSplit := measured()
	noSplit.Telemetry.Measured = model.NodeTelemetry{CPUTime: length(6000)}
	assert.Equal(t, append(slices.Clone(waits), "runtime 4.784s", "continuo_end 248ms", "whole 9.35s"),
		show(stages.Of(noSplit, *at(60000))), "nobody told how the runtime's time splits up")

	goesOn := measured()
	goesOn.Telemetry.RuntimeExitedAt, goesOn.Telemetry.Measured = nil, model.NodeTelemetry{}
	goesOn.FinishedAt, goesOn.Status, goesOn.EndRecordedAt = nil, run.AttemptRunning, nil
	assert.Equal(t, append(slices.Clone(waits), "runtime 5.682s so far", "whole 10s"),
		show(stages.Of(goesOn, *at(10000))), "the split comes with the attempt's end")
}

// The pod can tell that its main container ran when Kubernetes no longer can.
func TestOf_AMainContainerOnlyThePodToldOfDidRun(t *testing.T) {
	m := measured()
	m.Status, m.FailureReason = run.AttemptFailed, model.FailureReasonDeadlineExceeded
	m.StartedAt, m.FinishedAt = nil, nil
	m.Telemetry.RuntimeExitedAt, m.Telemetry.Measured = nil, model.NodeTelemetry{}
	assert.Equal(t, append(slices.Clone(waits), "runtime ?", "continuo_end ?", "whole 9.35s"),
		show(stages.Of(m, *at(60000))), "it told when the container started")

	m.Telemetry.MainContainerStartedAt, m.Telemetry.Measured = nil, measured().Telemetry.Measured
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start ?",
		"runtime_start ?", "warehouse_time ?", "runtime_work ?", "continuo_end ?", "whole 9.35s",
	}, show(stages.Of(m, *at(60000))), "it told how the container's time splits up")
}

// running is ended before it was over: its main container started at 4 s and
// nothing later is known.
func running() stages.Moments {
	m := ended()
	m.FinishedAt, m.Status, m.EndRecordedAt = nil, run.AttemptRunning, nil
	return m
}

func TestOf_ARunningAttemptIsInTheStageAfterItsLastKnownMoment(t *testing.T) {
	for name, tc := range map[string]struct {
		forget func(*stages.Moments)
		want   []string
	}{
		"waiting for its Job": {
			forget: func(m *stages.Moments) {
				m.Telemetry = &run.AttemptTelemetry{TaskReadyAt: at(0)}
				m.StartedAt = nil
			},
			want: []string{"continuo_lease_wait 1.5s", "continuo_wait 8.5s so far", "whole 10s"},
		},
		"waiting for a machine": {
			forget: func(m *stages.Moments) {
				m.Telemetry = &run.AttemptTelemetry{TaskReadyAt: at(0), JobCreatedAt: at(1620)}
				m.StartedAt = nil
			},
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 8.38s so far", "whole 10s",
			},
		},
		"its pod is starting": {
			forget: func(m *stages.Moments) { m.StartedAt = nil },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms",
				"kubernetes_start 7.98s so far", "whole 10s",
			},
		},
		"its runtime is running": {
			forget: func(*stages.Moments) {},
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms",
				"kubernetes_start 1.98s", "runtime 6s so far", "whole 10s",
			},
		},
		"its runtime has exited": {
			forget: func(m *stages.Moments) { m.FinishedAt = at(9000) },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms",
				"kubernetes_start 1.98s", "runtime 5s", "continuo_end 1s so far", "whole 10s",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := running()
			tc.forget(&m)
			assert.Equal(t, tc.want, show(stages.Of(m, *at(10000))))
		})
	}
}

func TestOf_TheStageAnAttemptEndedInLastsUntilItsEndIsRecorded(t *testing.T) {
	neverGotAMachine := ended()
	neverGotAMachine.Telemetry = &run.AttemptTelemetry{TaskReadyAt: at(0), JobCreatedAt: at(1620)}
	neverGotAMachine.StartedAt, neverGotAMachine.FinishedAt = nil, nil
	neverGotAMachine.Status, neverGotAMachine.FailureReason = run.AttemptFailed, model.FailureReasonMachineTimeout

	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 7.73s", "whole 9.35s",
	}, show(stages.Of(neverGotAMachine, *at(60000))))
}

func TestOf_TheLeaseWait(t *testing.T) {
	const wait = "continuo_wait 120ms"
	for name, tc := range map[string]struct {
		change func(*stages.Moments)
		want   []string // the stages before the Kubernetes wait
		whole  string
	}{
		"is 0 on a task whose lease was free": {
			change: func(m *stages.Moments) { m.Telemetry.TaskReadyAt = at(1500) },
			want:   []string{"continuo_lease_wait 0s", wait},
			whole:  "whole 7.85s",
		},
		"is no stage of a task that takes no lease": {
			change: func(m *stages.Moments) { m.Telemetry.TaskReadyAt = nil },
			want:   []string{wait},
			whole:  "whole 7.85s",
		},
		"is no stage of a later attempt": {
			change: func(m *stages.Moments) { m.First, m.Telemetry.TaskReadyAt = false, nil },
			want:   []string{wait},
			whole:  "whole 7.85s",
		},
		"is no stage of a later attempt that keeps no node telemetry": {
			change: func(m *stages.Moments) { m.First, m.Telemetry = false, nil },
			want:   []string{"continuo_wait ?"},
			whole:  "whole 7.85s",
		},
		"is unknown on a first attempt that keeps no node telemetry": {
			change: func(m *stages.Moments) { m.Telemetry = nil },
			want:   []string{"continuo_lease_wait ?", "continuo_wait ?"},
			whole:  "whole 7.85s",
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := ended()
			tc.change(&m)
			got := show(stages.Of(m, *at(60000)))
			assert.Equal(t, tc.want, got[:len(tc.want)])
			assert.Contains(t, got[len(tc.want)], "kubernetes_wait")
			assert.Equal(t, tc.whole, got[len(got)-1])
		})
	}
}

func TestOf_AnAttemptThatWasNeverDispatchedHasNoStages(t *testing.T) {
	refused := stages.Moments{First: true, Status: run.AttemptFailed, EndRecordedAt: at(0)}

	assert.Equal(t, []string{"whole 0s"}, show(stages.Of(refused, *at(60000))))
}

func TestOf_AMomentNobodyToldLeavesTheStagesItBoundsUnknown(t *testing.T) {
	for name, tc := range map[string]struct {
		forget func(*stages.Moments)
		want   []string
	}{
		"the Job's creation": {
			forget: func(m *stages.Moments) { m.Telemetry.JobCreatedAt = nil },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start 1.98s",
				"runtime 5s", "continuo_end 350ms", "whole 9.35s",
			},
		},
		"the pod's machine": {
			forget: func(m *stages.Moments) { m.Telemetry.PodHasMachineAt = nil },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait ?", "kubernetes_start ?",
				"runtime 5s", "continuo_end 350ms", "whole 9.35s",
			},
		},
		"the time the end was recorded": {
			forget: func(m *stages.Moments) { m.EndRecordedAt = nil },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms",
				"kubernetes_start 1.98s", "runtime 5s", "continuo_end ?", "whole 9s",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := ended()
			tc.forget(&m)
			assert.Equal(t, tc.want, show(stages.Of(m, *at(60000))))
		})
	}
}

// The kubelet tells the start and the end of the main container in whole
// seconds, and continuo's server time is a translation of the worker's clock, so
// a moment can look earlier than the one before it.
func TestOf_AMomentEarlierThanTheOneBeforeItGivesAStageOfNoLength(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*stages.Moments)
		want   []string
	}{
		"the lease wait": {
			change: func(m *stages.Moments) { m.Telemetry.TaskReadyAt = at(1700) },
			want: []string{
				"continuo_lease_wait 0s", "continuo_wait 0s", "kubernetes_wait 320ms", "kubernetes_start 1.98s",
				"runtime 5s", "continuo_end 350ms", "whole 7.65s",
			},
		},
		"the Job's creation": {
			change: func(m *stages.Moments) { m.Telemetry.JobCreatedAt = at(1400) },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 0s", "kubernetes_wait 520ms", "kubernetes_start 1.98s",
				"runtime 5s", "continuo_end 350ms", "whole 9.35s",
			},
		},
		"the main container's start, in whole seconds": {
			change: func(m *stages.Moments) { m.StartedAt = at(2000) },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 0s",
				"runtime 6.98s", "continuo_end 350ms", "whole 9.35s",
			},
		},
		"the recorded end": {
			change: func(m *stages.Moments) { m.EndRecordedAt = at(8900) },
			want: []string{
				"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
				"runtime 4.9s", "continuo_end 0s", "whole 8.9s",
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := ended()
			tc.change(&m)
			assert.Equal(t, tc.want, show(stages.Of(m, *at(60000))))
		})
	}

	t.Run("the clock of the reader", func(t *testing.T) {
		list, whole := stages.Of(running(), *at(3000))
		assert.Equal(t, "runtime 0s so far", show(list, whole)[4])
		assert.Equal(t, 3*time.Second, whole)
	})
}

func TestOf_TheStagesAddUpToTheWholeTime(t *testing.T) {
	// Moments between two milliseconds: each length rounded alone would lose
	// up to one of them.
	between := func(ms int) *time.Time {
		t := at(ms).Add(700 * time.Microsecond)
		return &t
	}
	addsUp := func(t *testing.T, m stages.Moments) {
		list, whole := stages.Of(m, *at(60000))
		var sum int64
		for _, s := range list {
			assert.Zero(t, s.Length%time.Millisecond, "%s is not a whole number of milliseconds", s.Name)
			sum += s.Length.Milliseconds()
		}
		assert.Equal(t, int64(9350), whole.Milliseconds())
		assert.Equal(t, whole.Milliseconds(), sum)
	}
	m := ended()
	m.Telemetry.TaskReadyAt, m.Telemetry.PodHasMachineAt = between(0), between(2020)
	m.EndRecordedAt = between(9350)
	addsUp(t, m)

	split := measured()
	split.Telemetry.TaskReadyAt, split.EndRecordedAt = between(0), between(9350)
	split.Telemetry.MainContainerStartedAt, split.Telemetry.RuntimeExitedAt = between(4318), between(9102)
	for _, part := range []**time.Duration{
		&split.Telemetry.Measured.RuntimeStart, &split.Telemetry.Measured.WarehouseTime, &split.Telemetry.Measured.RuntimeWork,
	} {
		longer := **part + 333*time.Microsecond
		*part = &longer
	}
	addsUp(t, split)
}

func TestOf_AnAttemptThatKeepsNoTelemetry(t *testing.T) {
	old := ended()
	old.Telemetry = nil

	assert.Equal(t, []string{
		"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?",
		"runtime 5s", "continuo_end 350ms", "whole 7.85s",
	}, show(stages.Of(old, *at(60000))), "its main container ran")

	goesOn := running()
	goesOn.Telemetry = nil
	assert.Equal(t, []string{
		"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?",
		"runtime 6s so far", "whole 8.5s",
	}, show(stages.Of(goesOn, *at(10000))), "its main container is running")

	old.StartedAt, old.FinishedAt = nil, nil
	old.Status, old.FailureReason = run.AttemptFailed, model.FailureReasonStartTimeout
	neverRan := []string{
		"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?", "whole 7.85s",
	}
	assert.Equal(t, neverRan, show(stages.Of(old, *at(60000))),
		"nothing says in which of the stages before its main container it ended")

	old.Status, old.FailureReason, old.EndRecordedAt = run.AttemptQueued, "", nil
	assert.Equal(t, neverRan, show(stages.Of(old, *at(9350))),
		"nothing says in which of the stages before its main container it is")
}

func TestOf_TheEndOfTheMainContainerCountsOnlyAfterItsStart(t *testing.T) {
	initStepFailed := ended()
	initStepFailed.StartedAt, initStepFailed.FinishedAt = nil, at(3000)
	initStepFailed.Status, initStepFailed.FailureReason = run.AttemptFailed, model.FailureReasonExitCode
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 7.33s",
		"whole 9.35s",
	}, show(stages.Of(initStepFailed, *at(60000))), "the end is an init step's")

	clockSetBack := ended()
	clockSetBack.FinishedAt = at(3000)
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
		"runtime ?", "continuo_end ?", "whole 9.35s",
	}, show(stages.Of(clockSetBack, *at(60000))), "an end before the start does not say when the container ended")
}

// An attempt's Job can be deleted, and its machine lost, while nobody watches:
// continuo then records an end it did not see.
func TestOf_AnEndNobodySawLeavesEveryStageSinceTheLastKnownMomentUnknown(t *testing.T) {
	// lost is ended whose end nobody saw, for reason.
	lost := func(reason model.FailureReason) stages.Moments {
		m := ended()
		m.FinishedAt, m.Status, m.FailureReason = nil, run.AttemptFailed, reason
		return m
	}
	started := lost(model.FailureReasonJobMissing)
	stopped := lost("")
	stopped.Status = run.AttemptStopped
	// Its Job reported success, and its pod was gone by then.
	succeeded := lost("")
	succeeded.Status, succeeded.StartedAt = run.AttemptSucceeded, nil
	hadAMachine := lost(model.FailureReasonNodeLost)
	hadAMachine.StartedAt = nil
	hadAJob := lost(model.FailureReasonJobMissing)
	hadAJob.StartedAt, hadAJob.Telemetry.PodHasMachineAt = nil, nil
	wasDispatched := lost(model.FailureReasonAttemptLost)
	wasDispatched.StartedAt, wasDispatched.Telemetry = nil, &run.AttemptTelemetry{TaskReadyAt: at(0)}
	keepsNoTelemetry := lost(model.FailureReasonJobMissing)
	keepsNoTelemetry.StartedAt, keepsNoTelemetry.Telemetry = nil, nil
	// The worker saw its main container end before someone deleted its Job.
	endWasSeen := lost(model.FailureReasonJobMissing)
	endWasSeen.FinishedAt = at(9000)

	for name, tc := range map[string]struct {
		m    stages.Moments
		want []string
	}{
		"its main container started": {started, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"its Job was deleted after its main container was seen to end": {endWasSeen, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
			"runtime 5s", "continuo_end 350ms", "whole 9.35s",
		}},
		"its main container started, and it was stopped": {stopped, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"it succeeded, and nobody told when its main container started": {succeeded, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start ?",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"its pod had a machine": {hadAMachine, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start ?",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"its Job was created": {hadAJob, []string{
			"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait ?", "kubernetes_start ?",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"it was dispatched": {wasDispatched, []string{
			"continuo_lease_wait 1.5s", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?",
			"runtime ?", "continuo_end ?", "whole 9.35s",
		}},
		"it keeps no node telemetry": {keepsNoTelemetry, []string{
			"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?",
			"runtime ?", "continuo_end ?", "whole 7.85s",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, show(stages.Of(tc.m, *at(60000))))
		})
	}
}
