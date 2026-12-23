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

// lateAfter is how much later than Kubernetes the worker may see that a pod has a
// machine and still give the closer time. Kubernetes' times are cut to the
// second, so a wait taken from two of them is up to a second off with no delay
// at all; past 2 seconds the worker's time is further off than they are.
const lateAfter = 2 * time.Second

// Seen is t with what obs, read at now on the worker's clock, shows of the
// attempt's pod; created is when Kubernetes says it created the attempt's Job.
// The pod's name, its machine and since when it has it are always of one pod:
// the first the worker saw with a machine or, until one has a machine, the first
// it saw. What t knows of a pod with a machine stands.
func (t Telemetry) Seen(obs Observation, created, now time.Time) Telemetry {
	for _, p := range obs.Pods {
		if t.MachineName == "" && (p.MachineName != "" || t.PodName == "") {
			t.PodName, t.MachineName = p.Name, p.MachineName
		}
		if t.MachineName != "" && t.PodName == p.Name && t.PodHasMachineAt.IsZero() {
			t.PodHasMachineAt = t.hasMachineSince(p, created, now)
		}
	}
	return t
}

// hasMachineSince returns since when p has its machine: since the worker saw it,
// by its watch or, while the watch has yet to show it, by the read at now. The
// time Kubernetes gives stands when the worker saw it late: the watch has not
// shown the machine of a pod that got further than that (a container started, or
// the pod finished or is being deleted), or the worker saw it more than lateAfter
// later than Kubernetes. How late is told by how long after its Job's creation
// the pod got its machine, by the worker and by Kubernetes, each on its own
// clock. For a Job whose creation the worker missed, Kubernetes' time of it
// stands on both sides, so there a worker's clock more than lateAfter ahead of
// Kubernetes' counts as late too, and both moments are then told by Kubernetes'
// clock. While neither the watch nor Kubernetes gives a time it is zero: the pod
// may have had its machine for long, and a later read can give one.
func (t Telemetry) hasMachineSince(p Pod, created, now time.Time) time.Time {
	saw := p.HasMachineAt
	switch {
	case p.ScheduledAt.IsZero():
		return saw
	case saw.IsZero() && (p.started() || p.Finished() || p.Deleting):
		return p.ScheduledAt
	case saw.IsZero():
		saw = now
	}
	if saw.Sub(t.JobCreatedAt)-p.ScheduledAt.Sub(created) > lateAfter {
		return p.ScheduledAt
	}
	return saw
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
