package attempt

import (
	"time"

	"github.com/carolsimone/continuo/worker/domain/clock"
)

// Telemetry is the node telemetry of an attempt the worker sees in
// Kubernetes: two of the attempt's moments, and where its pod runs. A field is
// zero while the worker does not know it.
type Telemetry struct {
	// JobCreatedAt is when the call that created the attempt's Job returned
	// to the worker. When the worker did not see it return, as after a
	// restart, it is the Job's creation time, which Kubernetes gives in whole
	// seconds.
	JobCreatedAt time.Time
	// PodHasMachineAt is when the worker saw that the attempt's pod has a
	// machine. When it did not see that happen, it is the time of the pod's
	// PodScheduled condition, which Kubernetes gives in whole seconds.
	PodHasMachineAt time.Time
	// PodName is the name of the attempt's pod, and MachineName the name of
	// the machine it runs on.
	PodName     string
	MachineName string
}

// Seen is t with what obs shows of the attempt's pod. The pod's name, its
// machine and since when it has it are always of one pod: the first the worker
// saw with a machine or, until one has a machine, the first it saw.
func (t Telemetry) Seen(obs Observation) Telemetry {
	if t.MachineName != "" {
		return t
	}
	for _, p := range obs.Pods {
		if p.MachineName != "" {
			t.PodName, t.MachineName, t.PodHasMachineAt = p.Name, p.MachineName, p.HasMachineAt
			return t
		}
	}
	if t.PodName == "" && len(obs.Pods) > 0 {
		t.PodName = obs.Pods[0].Name
	}
	return t
}

// InServerTime is t with its moments, which are on the worker's clock, in
// continuo's server time by the clock's reading r. While the clock has not
// been measured the moments are left out, since nobody could compare them with
// a time of another clock.
func (t Telemetry) InServerTime(r clock.Reading) Telemetry {
	for _, moment := range []*time.Time{&t.JobCreatedAt, &t.PodHasMachineAt} {
		if !moment.IsZero() {
			*moment, _ = r.ServerTime(*moment)
		}
	}
	return t
}
