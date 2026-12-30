package run

import (
	"cmp"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// AttemptTelemetry is the part of an attempt's node telemetry run-controller
// keeps beside the attempt: the moments the attempt itself does not hold, where
// its pod ran and how much memory it might use, and what the rest of it adds up
// to. TaskReadyAt is set at the attempt's dispatch, on run-controller's clock;
// reports tell the rest, the moments in continuo's server time, and until then a
// moment is nil and a name empty. It is for showing people where the attempt's
// time went (package stages): nothing is decided from it.
type AttemptTelemetry struct {
	// TaskReadyAt is when the attempt's task was ready to be dispatched: its
	// continuo lease wait starts there and ends at the dispatch. It is the time
	// of the dispatch when the node's lease was free, and nil when there is no
	// lease wait: on a task that takes no lease, such as a test, and on every
	// attempt after a task's first.
	TaskReadyAt *time.Time
	// JobCreatedAt is when the attempt's Job was created, and PodHasMachineAt
	// when its pod got its machine.
	JobCreatedAt    *time.Time
	PodHasMachineAt *time.Time
	// PodName is the name of the attempt's pod, and MachineName the name of the
	// machine it runs on.
	PodName     string
	MachineName string
	// MemoryLimitBytes is the memory limit of the attempt's main container, as
	// its Job in Kubernetes gave it; nil while no report has told it.
	MemoryLimitBytes *int64
	// MainContainerStartedAt, CodeStartedAt and RuntimeExitedAt are when the
	// pod's main container started, when the node's runtime handed over to the
	// node's code, and when the runtime exited, as the pod told them. The
	// attempt's own StartedAt and FinishedAt are the first and the last as
	// Kubernetes tells them, in whole seconds.
	MainContainerStartedAt *time.Time
	CodeStartedAt          *time.Time
	RuntimeExitedAt        *time.Time
	// Measured is what the report of the attempt's end says the rest adds up to;
	// it holds nothing until then, and on an attempt whose pod told nothing.
	Measured model.NodeTelemetry
}

// with is t with everything rep tells that t does not hold. The pod's name, its
// machine and since when it has it are always of one pod: the first one told
// with a machine or, while none has one, the first one told. So what t holds
// stays, whatever order the reports arrive in, except the name of a pod with no
// machine, which gives way to the pod that got one.
func (t AttemptTelemetry) with(rep AttemptReport) AttemptTelemetry {
	var pod, machine string
	if rep.PodName != nil {
		pod = *rep.PodName
	}
	if rep.MachineName != nil {
		machine = *rep.MachineName
	}
	t.JobCreatedAt = cmp.Or(t.JobCreatedAt, rep.JobCreatedAt)
	if t.MachineName == "" && (machine != "" || t.PodName == "") {
		t.PodName, t.MachineName = pod, machine
	}
	if t.PodHasMachineAt == nil && t.PodName == pod {
		t.PodHasMachineAt = rep.PodHasMachineAt
	}
	t.MemoryLimitBytes = cmp.Or(t.MemoryLimitBytes, rep.MemoryLimitBytes)
	t.MainContainerStartedAt = cmp.Or(t.MainContainerStartedAt, rep.MainContainerStartedAt)
	t.CodeStartedAt = cmp.Or(t.CodeStartedAt, rep.CodeStartedAt)
	t.RuntimeExitedAt = cmp.Or(t.RuntimeExitedAt, rep.RuntimeExitedAt)
	if rep.NodeTelemetry != nil {
		t.Measured = *rep.NodeTelemetry
	}
	return t
}
