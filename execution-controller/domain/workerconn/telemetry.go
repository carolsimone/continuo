package workerconn

import "time"

// Telemetry is the moments of an attempt its worker told, where its pod runs and
// how much memory it may use. A time is nil, a name empty and the memory limit
// zero, while the worker has not told it. The moments are in server time, which
// the worker turned its own clock's into. They are for showing people where an
// attempt's time went: nothing is decided by comparing them with a time of
// another clock.
type Telemetry struct {
	// JobCreatedAt is when the attempt's Job was created, and PodHasMachineAt
	// when its pod got its machine.
	JobCreatedAt    *time.Time
	PodHasMachineAt *time.Time
	// PodName is the name of the attempt's pod, and MachineName the name of
	// the machine it runs on.
	PodName     string
	MachineName string
	// MemoryLimitBytes is the memory limit of the attempt's main container, as
	// its Job in Kubernetes gives it. A worker of an earlier version tells none.
	MemoryLimitBytes int64
	// MainContainerStartedAt is when the attempt's main container started,
	// CodeStartedAt when the node's code started, and RuntimeExitedAt when the
	// node's runtime exited. The worker has all three from the pod itself.
	MainContainerStartedAt *time.Time
	CodeStartedAt          *time.Time
	RuntimeExitedAt        *time.Time
}

// Merge returns t with everything next tells that t does not know, and whether
// it added any. The pod's name, its machine and since when it has it are always
// of one pod: the first one seen with a machine or, while none has one, the
// first one seen. So what t knows is kept, except the name of a pod with no
// machine, which gives way to the pod that got one.
func (t Telemetry) Merge(next Telemetry) (Telemetry, bool) {
	known := t
	if t.JobCreatedAt == nil {
		t.JobCreatedAt = next.JobCreatedAt
	}
	if t.MachineName == "" && (next.MachineName != "" || t.PodName == "") {
		t.PodName, t.MachineName = next.PodName, next.MachineName
	}
	if t.PodHasMachineAt == nil && t.PodName == next.PodName {
		t.PodHasMachineAt = next.PodHasMachineAt
	}
	if t.MemoryLimitBytes == 0 {
		t.MemoryLimitBytes = next.MemoryLimitBytes
	}
	if t.MainContainerStartedAt == nil {
		t.MainContainerStartedAt = next.MainContainerStartedAt
	}
	if t.CodeStartedAt == nil {
		t.CodeStartedAt = next.CodeStartedAt
	}
	if t.RuntimeExitedAt == nil {
		t.RuntimeExitedAt = next.RuntimeExitedAt
	}
	return t, t != known
}
