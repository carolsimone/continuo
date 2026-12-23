package attempt_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/stretchr/testify/assert"
)

var (
	created = time.Date(2026, 12, 23, 9, 0, 0, 120_000_000, time.UTC)
	placed  = time.Date(2026, 12, 23, 9, 0, 1, 480_000_000, time.UTC)
)

func podsOf(pods ...attempt.Pod) attempt.Observation {
	return attempt.Observation{JobPresent: true, Pods: pods}
}

// The worker learns of an attempt's pod first its name, then its machine and
// since when it has it; what it knew stays, the Job's creation too.
func TestSeenAddsThePodThenItsMachine(t *testing.T) {
	known := attempt.Telemetry{JobCreatedAt: created}

	assert.Equal(t, known, known.Seen(podsOf()), "a Job with no pod yet tells nothing new")

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-x"}))
	assert.Equal(t, attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x"}, known)

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-x", MachineName: "machine-1", HasMachineAt: placed}))
	want := attempt.Telemetry{JobCreatedAt: created, PodName: "job-1-x", MachineName: "machine-1", PodHasMachineAt: placed}
	assert.Equal(t, want, known)

	assert.Equal(t, want, known.Seen(podsOf()), "a pod that is gone is still known")
	assert.Equal(t, want, known.Seen(podsOf(attempt.Pod{Name: "job-1-y", MachineName: "machine-2", HasMachineAt: placed.Add(time.Minute)})),
		"the first pod that got a machine stands")
}

// The pod, its machine and its moment are always of one pod: the one that got
// a machine, even when another was seen first.
func TestSeenNamesThePodThatGotAMachine(t *testing.T) {
	known := attempt.Telemetry{}.Seen(podsOf(attempt.Pod{Name: "job-1-a"}))

	known = known.Seen(podsOf(attempt.Pod{Name: "job-1-a"}, attempt.Pod{Name: "job-1-b", MachineName: "machine-1", HasMachineAt: placed}))

	assert.Equal(t, attempt.Telemetry{PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: placed}, known)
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
