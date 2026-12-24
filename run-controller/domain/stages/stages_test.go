package stages_test

import (
	"fmt"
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

// ended is a first attempt that waited 1.5 s for its node's lease and ended:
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
		Ended: true, EndRecordedAt: at(9350),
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

// running is ended before it was over: its main container started at 4 s and
// nothing later is known.
func running() stages.Moments {
	m := ended()
	m.FinishedAt, m.Ended, m.EndRecordedAt = nil, false, nil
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
	refused := stages.Moments{First: true, Ended: true, EndRecordedAt: at(0)}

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
				"runtime 5s", "continuo_end 0s", "whole 9s",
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
		assert.Equal(t, 4*time.Second, whole)
	})
}

func TestOf_TheStagesAddUpToTheWholeTime(t *testing.T) {
	// Moments between two milliseconds: each length rounded alone would lose
	// up to one of them.
	between := func(ms int) *time.Time {
		t := at(ms).Add(700 * time.Microsecond)
		return &t
	}
	m := ended()
	m.Telemetry.TaskReadyAt, m.Telemetry.PodHasMachineAt = between(0), between(2020)
	m.StartedAt = at(4000)
	m.EndRecordedAt = between(9350)

	list, whole := stages.Of(m, *at(60000))

	var sum int64
	for _, s := range list {
		assert.Zero(t, s.Length%time.Millisecond, "%s is not a whole number of milliseconds", s.Name)
		sum += s.Length.Milliseconds()
	}
	assert.Equal(t, int64(9350), whole.Milliseconds())
	assert.Equal(t, whole.Milliseconds(), sum)
}

func TestOf_AnAttemptThatKeepsNoTelemetry(t *testing.T) {
	old := ended()
	old.Telemetry = nil

	assert.Equal(t, []string{
		"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?",
		"runtime 5s", "continuo_end 350ms", "whole 7.85s",
	}, show(stages.Of(old, *at(60000))), "its main container ran")

	old.StartedAt, old.FinishedAt = nil, nil
	neverRan := []string{
		"continuo_lease_wait ?", "continuo_wait ?", "kubernetes_wait ?", "kubernetes_start ?", "whole 7.85s",
	}
	assert.Equal(t, neverRan, show(stages.Of(old, *at(60000))),
		"nothing says in which of the stages before its main container it ended")

	old.Ended, old.EndRecordedAt = false, nil
	assert.Equal(t, neverRan, show(stages.Of(old, *at(9350))),
		"nothing says in which of the stages before its main container it is")
}

func TestOf_TheEndOfTheMainContainerCountsOnlyAfterItsStart(t *testing.T) {
	initStepFailed := ended()
	initStepFailed.StartedAt, initStepFailed.FinishedAt = nil, at(3000)
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 7.33s",
		"whole 9.35s",
	}, show(stages.Of(initStepFailed, *at(60000))), "the end is an init step's")

	noEndTime := ended()
	noEndTime.FinishedAt = &time.Time{}
	assert.Equal(t, []string{
		"continuo_lease_wait 1.5s", "continuo_wait 120ms", "kubernetes_wait 400ms", "kubernetes_start 1.98s",
		"runtime 5.35s", "whole 9.35s",
	}, show(stages.Of(noEndTime, *at(60000))), "Kubernetes gave no time for the end")
}
