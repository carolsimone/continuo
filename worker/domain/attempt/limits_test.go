package attempt_test

import (
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
)

// An attempt whose Job may wait an hour for a machine is given up when that
// hour is over, when its pod then starts no container within its start timeout,
// and when the pod outlives its own deadline or the Job the longest it may
// exist, by a grace. The start timeout and the deadline count from the moment
// the pod got its machine, however long it waited for one.
func TestAnAttemptRunsOutOfTimeByTheLimitThatPassed(t *testing.T) {
	limits := attempt.LimitsOf(recipe.Job{MachineTimeoutSeconds: 3600, StartTimeoutSeconds: 900, DeadlineSeconds: 4500})
	const grace = time.Minute
	created := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	after := func(d time.Duration) time.Time { return created.Add(d) }
	unschedulable := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		NoMachineReason: "0/3 nodes are available: 3 Insufficient memory."}}}
	fresh := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending"}}}
	noPod := attempt.Observation{JobPresent: true}
	creating := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending", MachineName: "machine-1"}}}

	for name, c := range map[string]struct {
		obs     attempt.Observation
		reached attempt.Reached
		now     time.Time
		ending  pkgmodel.WorkerEnding
		text    string
	}{
		"it waits for a machine past its start timeout": {obs: unschedulable, now: after(59*time.Minute + 59*time.Second)},
		"no machine took its pod in time": {obs: unschedulable, now: after(time.Hour), ending: pkgmodel.WorkerEndingMachineTimeout,
			text: "no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory."},
		"no machine took its pod and Kubernetes says nothing": {obs: fresh, now: after(time.Hour), ending: pkgmodel.WorkerEndingMachineTimeout,
			text: "no machine for 60 minutes: Kubernetes has not said why"},
		"Kubernetes created no pod in time": {obs: noPod, now: after(time.Hour), ending: pkgmodel.WorkerEndingMachineTimeout,
			text: "no machine for 60 minutes: the Job has no pod: a missing Job ServiceAccount, a ResourceQuota, a LimitRange or an admission policy keeps Kubernetes from creating one"},
		"its pod got a machine at the last second": {obs: creating, reached: attempt.Reached{HasMachine: true, MachineAt: after(59*time.Minute + 59*time.Second)},
			now: after(time.Hour)},
		"its pod has a machine since an unknown moment": {obs: creating, reached: attempt.Reached{HasMachine: true}, now: after(time.Hour)},
		"its pod waited, and starts within its start timeout": {obs: creating, reached: attempt.Reached{HasMachine: true, MachineAt: after(30 * time.Minute)},
			now: after(44*time.Minute + 59*time.Second)},
		"its pod waited, and started nothing within its start timeout": {obs: creating, reached: attempt.Reached{HasMachine: true, MachineAt: after(30 * time.Minute)},
			now: after(45 * time.Minute), ending: pkgmodel.WorkerEndingStartTimeout,
			text: "no container of the pod had started 15 minutes after it got its machine"},
		"its pod started a container, and a later read shows no pod": {obs: noPod,
			reached: attempt.Reached{HasMachine: true, MachineAt: after(time.Minute), Started: true}, now: after(time.Hour)},
		"its pod is within the grace past its deadline": {obs: creating,
			reached: attempt.Reached{HasMachine: true, MachineAt: after(time.Minute), Started: true}, now: after(76*time.Minute + 59*time.Second)},
		"its pod outlived its deadline": {obs: creating,
			reached: attempt.Reached{HasMachine: true, MachineAt: after(time.Minute), Started: true}, now: after(77 * time.Minute),
			ending: pkgmodel.WorkerEndingDeadlineExceeded, text: "the pod ran past its deadline of 1h15m0s and Kubernetes had not stopped it"},
		"its Job outlived the longest it may exist": {obs: creating, reached: attempt.Reached{HasMachine: true, Started: true}, now: after(136 * time.Minute),
			ending: pkgmodel.WorkerEndingDeadlineExceeded, text: "the Job ran past its deadline of 2h15m0s and Kubernetes had not stopped it"},
	} {
		t.Run(name, func(t *testing.T) {
			judged, passed := limits.Passed(c.obs, c.reached, created, c.now, grace)
			assert.Equal(t, c.ending != "", passed)
			assert.Equal(t, attempt.Judged{Ending: c.ending, Text: c.text}, judged)
		})
	}
}

// A Job whose recipe names no machine timeout, such as a dependents drop's,
// counts its start timeout and its deadline from its own creation, the wait for
// a machine included.
func TestWithoutAMachineTimeoutEveryLimitCountsFromTheJobsCreation(t *testing.T) {
	limits := attempt.LimitsOf(recipe.Job{StartTimeoutSeconds: 20, DeadlineSeconds: 30})
	const grace = time.Minute
	created := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	late := attempt.Reached{HasMachine: true, MachineAt: created.Add(15 * time.Second)}
	creating := attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending", MachineName: "machine-1"}}}

	_, passed := limits.Passed(creating, late, created, created.Add(19*time.Second), grace)
	assert.False(t, passed)

	judged, passed := limits.Passed(creating, late, created, created.Add(20*time.Second), grace)
	assert.True(t, passed)
	assert.Equal(t, attempt.Judged{Ending: pkgmodel.WorkerEndingStartTimeout,
		Text: "no container of the pod had started 20s after the Job was created"}, judged)

	judged, passed = limits.Passed(attempt.Observation{JobPresent: true}, attempt.Reached{}, created, created.Add(20*time.Second), grace)
	assert.True(t, passed)
	assert.Equal(t, attempt.Judged{Ending: pkgmodel.WorkerEndingStartTimeout, Text: "20s after the Job was created, the Job had no pod: " +
		"a missing Job ServiceAccount, a ResourceQuota, a LimitRange or an admission policy keeps Kubernetes from creating one"}, judged)

	late.Started = true
	_, passed = limits.Passed(creating, late, created, created.Add(89*time.Second), grace)
	assert.False(t, passed)
	judged, passed = limits.Passed(creating, late, created, created.Add(90*time.Second), grace)
	assert.True(t, passed)
	assert.Equal(t, attempt.Judged{Ending: pkgmodel.WorkerEndingDeadlineExceeded,
		Text: "the Job ran past its deadline of 30s and Kubernetes had not stopped it"}, judged)
}
