package attempt_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/stretchr/testify/assert"
)

// The moments on the worker's clock, when it read them, and the same ones as
// Kubernetes gives them, in whole seconds of a clock an hour behind.
var (
	created    = time.Date(2026, 12, 23, 9, 0, 0, 120_000_000, time.UTC)
	placed     = time.Date(2026, 12, 23, 9, 0, 1, 480_000_000, time.UTC)
	read       = time.Date(2026, 12, 23, 9, 0, 1, 500_000_000, time.UTC)
	k8sCreated = time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	k8sPlaced  = time.Date(2026, 12, 23, 8, 0, 1, 0, time.UTC)
)

func podsOf(pods ...attempt.Pod) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: pods}
}

// The worker learns of an attempt's pod first its name, then its machine and
// since when it has it; what it knew stays, the Job's creation too.
func TestSeenAddsThePodThenItsMachine(t *testing.T) {
	known := attempt.Telemetry{JobCreatedAt: created}

	assert.Equal(t, known, known.Seen(podsOf(), k8sCreated, read), "a Job with no pod yet tells nothing new")

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-x"}), k8sCreated, read)
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x"}, known)

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-x", MachineName: "machine-1", HasMachineAt: placed, ScheduledAt: k8sPlaced}), k8sCreated, read)
	want := attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x", MachineName: "machine-1", PodHasMachineAt: placed}
	assert.Equal(t, want, known)

	assert.Equal(t, want, known.Seen(podsOf(), k8sCreated, read), "a pod that is gone is still known")
	assert.Equal(t, want, known.Seen(podsOf(attempt.Pod{Name: "job-1-y", MachineName: "machine-2", HasMachineAt: placed.Add(time.Minute)}), k8sCreated, read),
		"the first pod that got a machine stands")
}

// A watch that broke shows a machine long after the pod got it: the worker then
// tells the time Kubernetes gives. It compares how long each side says the pod
// waited since its Job was created, each on its own clock, so clocks that
// differ, here by an hour, make no machine late. Up to 2 seconds more is no
// delay: Kubernetes' times are whole seconds. Nor is less: the call that created
// the Job may return after the pod got its machine.
func TestSeenTakesKubernetesTimeForAMachineTheWatchShowedLate(t *testing.T) {
	for _, c := range []struct {
		shown time.Time
		want  time.Time
	}{
		{shown: placed, want: placed},
		{shown: created.Add(3 * time.Second), want: created.Add(3 * time.Second)},
		{shown: created.Add(3*time.Second + time.Millisecond), want: k8sPlaced},
		{shown: created.Add(-4 * time.Second), want: created.Add(-4 * time.Second)},
		{shown: created.Add(time.Hour), want: k8sPlaced},
	} {
		known := attempt.Telemetry{JobCreatedAt: created}.Seen(
			podsOf(attempt.Pod{Name: "job-1-x", MachineName: "machine-1", HasMachineAt: c.shown, ScheduledAt: k8sPlaced}), k8sCreated, read)

		assert.Equal(t, c.want, known.PodHasMachineAt, "shown %s after the Job was created, 1 second later by Kubernetes", c.shown.Sub(created))
	}
}

// A worker that restarted holds Kubernetes' time of the Job's creation, so it has
// no wait of its own to compare. A clock of its own that is ahead, here by an
// hour, looks like a late watch to it, and it takes Kubernetes' time. A clock that
// is behind, here by 5 seconds, looks like no delay: the watch's time stands,
// which the worker's clock offset turns into the right server time.
func TestSeenAfterARestartTakesKubernetesTimeOnlyForALateMachine(t *testing.T) {
	restarted := attempt.Telemetry{JobCreatedAt: k8sCreated}
	sameClock := k8sPlaced.Add(480 * time.Millisecond)

	for _, c := range []struct{ shown, want time.Time }{
		{shown: sameClock, want: sameClock},
		{shown: placed, want: k8sPlaced},
		{shown: sameClock.Add(-5 * time.Second), want: sameClock.Add(-5 * time.Second)},
	} {
		known := restarted.Seen(
			podsOf(attempt.Pod{Name: "job-1-x", MachineName: "machine-1", HasMachineAt: c.shown, ScheduledAt: k8sPlaced}), k8sCreated, read)

		assert.Equal(t, attempt.Telemetry{JobCreatedAt: k8sCreated, PodName: "job-1-x", MachineName: "machine-1", PodHasMachineAt: c.want}, known)
	}
}

// A read can show a pod's machine before the watch does: the worker saw it at
// that read, and the pod may be gone before the watch shows it. The time
// Kubernetes gives stands when the read came more than 2 seconds late, and for a
// pod that is further than that, since a container of it started, it finished or
// it is being deleted: it got its machine a while ago.
func TestSeenTellsAMachineTheWatchHasYetToShow(t *testing.T) {
	known := attempt.Telemetry{JobCreatedAt: created}
	onMachine := attempt.Pod{Name: "job-1-x", MachineName: "machine-1", ScheduledAt: k8sPlaced}

	for _, c := range []struct{ read, want time.Time }{
		{read: read, want: read},
		{read: read.Add(2 * time.Second), want: k8sPlaced},
	} {
		assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x", MachineName: "machine-1", PodHasMachineAt: c.want},
			known.Seen(podsOf(onMachine), k8sCreated, c.read))
	}

	started, finished, deleting := onMachine, onMachine, onMachine
	started.Inits = []attempt.Container{{Name: "stage-in", StartedAt: &placed}}
	finished.Phase = attempt.PhaseFailed
	deleting.Deleting = true
	for name, pod := range map[string]attempt.Pod{"started": started, "finished": finished, "deleting": deleting} {
		assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x", MachineName: "machine-1", PodHasMachineAt: k8sPlaced},
			known.Seen(podsOf(pod), k8sCreated, read), name)
	}
}

// A pod can show its machine before anything says since when it has it: a pod
// that got it without the scheduler has no scheduled condition at first. The
// next read of that pod that gives a time adds it, one of another pod does not.
func TestSeenAddsATimeThatComesAfterTheMachine(t *testing.T) {
	deleting := attempt.Pod{Name: "job-1-x", MachineName: "machine-1", Deleting: true}
	known := attempt.Telemetry{JobCreatedAt: created}.Seen(podsOf(deleting), k8sCreated, read)
	want := attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x", MachineName: "machine-1"}
	assert.Equal(t, want, known)

	other := attempt.Pod{Name: "job-1-w", MachineName: "machine-2", HasMachineAt: placed.Add(time.Minute), ScheduledAt: k8sPlaced.Add(time.Minute)}
	assert.Equal(t, want, known.Seen(podsOf(other, deleting), k8sCreated, read))

	byKubernetes, byTheWatch := deleting, deleting
	byKubernetes.ScheduledAt = k8sPlaced
	byTheWatch.HasMachineAt = placed
	want.PodHasMachineAt = k8sPlaced
	assert.Equal(t, want, known.Seen(podsOf(other, byKubernetes), k8sCreated, read))
	want.PodHasMachineAt = placed
	assert.Equal(t, want, known.Seen(podsOf(byTheWatch), k8sCreated, read))
}

// The pod, its machine and its moment are always of one pod: the one that got
// a machine, even when another was seen first.
func TestSeenNamesThePodThatGotAMachine(t *testing.T) {
	known := attempt.Telemetry{JobCreatedAt: created}.Seen(podsOf(attempt.Pod{Name: "job-1-a"}), k8sCreated, read)

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-a"}, attempt.Pod{Name: "job-1-b", MachineName: "machine-1", HasMachineAt: placed}), k8sCreated, read)

	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: placed}, known)
}

// The worker tells its moments in continuo's server time: a clock 3 seconds
// ahead is taken back 3 seconds. While it has not measured its clock it tells
// the names alone.
func TestInServerTimeTakesTheClockOffsetOff(t *testing.T) {
	known := attempt.Telemetry{JobCreatedAt: created, PodHasMachineAt: placed, PodName: "job-1-x", MachineName: "machine-1"}

	assert.Equal(t, attempt.Telemetry{
		JobCreatedAt:    time.Date(2026, 12, 23, 8, 59, 57, 120_000_000, time.UTC),
		PodHasMachineAt: time.Date(2026, 12, 23, 8, 59, 58, 480_000_000, time.UTC),
		PodName:         "job-1-x", MachineName: "machine-1",
	}, known.InServerTime(clock.Reading{Offset: 3 * time.Second, Known: true}))
	assert.Equal(t, attempt.Telemetry{PodName: "job-1-x", MachineName: "machine-1"}, known.InServerTime(clock.Reading{}))
	assert.Equal(t, attempt.Telemetry{PodName: "job-1-x"},
		attempt.Telemetry{PodName: "job-1-x"}.InServerTime(clock.Reading{Offset: 3 * time.Second, Known: true}), "a moment not known yet stays unknown")
}
