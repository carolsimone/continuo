package workerconn_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/stretchr/testify/assert"
)

func second(n int) *time.Time {
	t := time.Date(2026, 12, 23, 9, 0, n, 0, time.UTC)
	return &t
}

// The pod's name, its machine and since when it has it are of one pod: the
// name of a pod that waits for a machine gives way to the pod that got one, and
// that pod's three facts stand from then on.
func TestTelemetry_ThePodThatGotAMachineStands(t *testing.T) {
	named, changed := workerconn.Telemetry{JobCreatedAt: second(1)}.Merge(workerconn.Telemetry{JobCreatedAt: second(2), PodName: "job-1-a"})
	assert.True(t, changed)
	assert.Equal(t, workerconn.Telemetry{JobCreatedAt: second(1), PodName: "job-1-a"}, named)

	placed, changed := named.Merge(workerconn.Telemetry{PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: second(3)})
	assert.True(t, changed)
	want := workerconn.Telemetry{JobCreatedAt: second(1), PodName: "job-1-b", MachineName: "machine-1", PodHasMachineAt: second(3)}
	assert.Equal(t, want, placed)

	later, changed := placed.Merge(workerconn.Telemetry{PodName: "job-1-c", MachineName: "machine-2", PodHasMachineAt: second(9)})
	assert.False(t, changed)
	assert.Equal(t, want, later)
}

// While no pod has a machine, the first one named stands.
func TestTelemetry_TheFirstPodThatWaitsIsNamed(t *testing.T) {
	first := workerconn.Telemetry{PodName: "job-1-a"}

	later, changed := first.Merge(workerconn.Telemetry{PodName: "job-1-b"})

	assert.False(t, changed)
	assert.Equal(t, first, later)
}

// A worker that has not measured its clock tells the machine without since
// when the pod has it. The moment it tells later is added when it is the same
// pod's, and left out when it is another's.
func TestTelemetry_AMomentToldAfterItsMachineIsTheSamePods(t *testing.T) {
	untimed := workerconn.Telemetry{PodName: "job-1-a", MachineName: "machine-1"}

	timed, changed := untimed.Merge(workerconn.Telemetry{PodName: "job-1-a", MachineName: "machine-1", PodHasMachineAt: second(3)})
	assert.True(t, changed)
	assert.Equal(t, second(3), timed.PodHasMachineAt)

	others, changed := untimed.Merge(workerconn.Telemetry{PodName: "job-1-b", MachineName: "machine-2", PodHasMachineAt: second(3)})
	assert.False(t, changed)
	assert.Equal(t, untimed, others)
}
