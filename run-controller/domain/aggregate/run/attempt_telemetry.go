package run

import "time"

// AttemptTelemetry is the part of an attempt's node telemetry run-controller
// keeps beside the attempt: the moments the attempt itself does not hold, and
// where its pod ran. TaskReadyAt is set at the attempt's dispatch, on
// run-controller's clock; reports tell the rest, the moments in continuo's server
// time, and until then a moment is nil and a name empty. It is for showing people
// where the attempt's time went (package stages): nothing is decided from it.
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
	if t.JobCreatedAt == nil {
		t.JobCreatedAt = rep.JobCreatedAt
	}
	if t.MachineName == "" && (machine != "" || t.PodName == "") {
		t.PodName, t.MachineName = pod, machine
	}
	if t.PodHasMachineAt == nil && t.PodName == pod {
		t.PodHasMachineAt = rep.PodHasMachineAt
	}
	return t
}
