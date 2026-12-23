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
	// machine. When it did not see that happen, or saw it late, it is the time
	// of the pod's PodScheduled condition, which Kubernetes gives in whole
	// seconds.
	PodHasMachineAt time.Time
	// PodName is the name of the attempt's pod, and MachineName the name of
	// the machine it runs on.
	PodName     string
	MachineName string
}

// watchDelay is how far off Kubernetes' time the worker's watch may show that a
// pod has a machine and still give the closer time. Kubernetes' times are cut to
// the second, so a wait taken from two of them is up to a second off with no
// delay at all; past 2 seconds the watch is further off than they are.
const watchDelay = 2 * time.Second

// Seen is t with what obs shows of the attempt's pod; created is when Kubernetes
// says it created the attempt's Job. The pod's name, its machine and since when
// it has it are always of one pod: the first the worker saw with a machine or,
// until one has a machine, the first it saw.
func (t Telemetry) Seen(obs Observation, created time.Time) Telemetry {
	if t.MachineName != "" {
		return t
	}
	for _, p := range obs.Pods {
		if at, known := t.hasMachineSince(p, created); known {
			t.PodName, t.MachineName, t.PodHasMachineAt = p.Name, p.MachineName, at
			return t
		}
	}
	if t.PodName == "" && len(obs.Pods) > 0 {
		t.PodName = obs.Pods[0].Name
	}
	return t
}

// hasMachineSince returns since when p has its machine, and false while p has
// none or the worker's watch has yet to show it. The watch's time stands unless
// the watch is behind: it has not shown the machine of a pod that got further
// than that (a container started, or the pod finished or is being deleted), or
// its time is off (watchIsOff). The time Kubernetes gives stands then.
func (t Telemetry) hasMachineSince(p Pod, created time.Time) (time.Time, bool) {
	switch {
	case p.MachineName == "":
		return time.Time{}, false
	case p.HasMachineAt.IsZero():
		return p.ScheduledAt, p.started() || p.Finished() || p.Deleting
	case !p.ScheduledAt.IsZero() && t.watchIsOff(p, created):
		return p.ScheduledAt, true
	default:
		return p.HasMachineAt, true
	}
}

// watchIsOff reports whether the watch's time of the machine of p gives way to
// Kubernetes'. It compares how long the pod waited for its machine after its Job
// was created, by the worker and by Kubernetes, each on its own clock. A wait
// more than watchDelay longer by the worker means that the watch was late. A
// shorter one means only that the call that created the Job was slow to return.
// When the worker missed that call, both waits start at Kubernetes' time of the
// creation, so a difference of more than watchDelay either way means that the two
// clocks differ: both moments are then told by Kubernetes' clock.
func (t Telemetry) watchIsOff(p Pod, created time.Time) bool {
	late := p.HasMachineAt.Sub(t.JobCreatedAt) - p.ScheduledAt.Sub(created)
	missedCreation := t.JobCreatedAt.Equal(created)
	return late > watchDelay || (missedCreation && late < -watchDelay)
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
