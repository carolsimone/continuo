package attempt

import (
	"fmt"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// Limits are the time limits of an attempt's Job.
type Limits struct {
	// Machine is the machine timeout: how long the Job may wait, from its
	// creation, until its pod has a machine. Start and Deadline then count from
	// the moment the pod got it. Zero is a Job with no such wait of its own,
	// whose Start and Deadline count from its creation.
	Machine time.Duration
	// Start is the start timeout: how long the pod may take to start a
	// container, init or main.
	Start time.Duration
	// Deadline is how long the pod may exist, its start included.
	Deadline time.Duration
}

// LimitsOf returns the time limits a recipe gives its Job j.
func LimitsOf(j recipe.Job) Limits {
	return Limits{Machine: time.Duration(j.MachineTimeoutSeconds) * time.Second,
		Start: time.Duration(j.StartTimeoutSeconds) * time.Second, Deadline: time.Duration(j.DeadlineSeconds) * time.Second}
}

// Reached is how far the reads of an attempt showed it to have come. A later
// read that shows no pod left does not undo it.
type Reached struct {
	// HasMachine is whether the attempt's pod got a machine, and MachineAt since
	// when it has it, zero while that moment is not known.
	HasMachine bool
	MachineAt  time.Time
	// Started is whether a container of the pod, init or main, started.
	Started bool
}

// Passed returns how the worker judges, at now, an attempt whose Job was
// created at created, that has come as far as reached and of which obs is the
// last read, once one of the limits l passed; passed is false while none has.
// They are, in this order: the machine timeout of a pod that has no machine,
// the start timeout of one that started no container, and the deadline of the
// pod, then of the whole Job, each by more than grace: Kubernetes ends those
// two itself, and the worker only when it did not.
//
// A pod that got a machine at a moment nobody knows yet is judged by the whole
// Job's deadline alone, until a read tells the moment.
func (l Limits) Passed(obs Observation, reached Reached, created, now time.Time, grace time.Duration) (j Judged, passed bool) {
	if l.Machine == 0 {
		return l.passedSinceCreation(obs, reached, now.Sub(created), grace)
	}
	if !reached.HasMachine && !reached.Started && now.Sub(created) >= l.Machine {
		return Judged{Ending: pkgmodel.WorkerEndingMachineTimeout,
			Text: "no machine for " + inMinutes(l.Machine) + ": " + obs.noMachineReason()}, true
	}
	if !reached.MachineAt.IsZero() {
		onMachine := now.Sub(reached.MachineAt)
		if !reached.Started && onMachine >= l.Start {
			return Judged{Ending: pkgmodel.WorkerEndingStartTimeout,
				Text: fmt.Sprintf("no container of the pod had started %s after it got its machine", inMinutes(l.Start))}, true
		}
		if onMachine >= l.Deadline+grace {
			return ranPastDeadline("pod", l.Deadline), true
		}
	}
	if lifetime := l.Machine + l.Deadline; now.Sub(created) >= lifetime+grace {
		return ranPastDeadline("Job", lifetime), true
	}
	return Judged{}, false
}

// passedSinceCreation is Passed for a Job of the age age that has no machine
// timeout.
func (l Limits) passedSinceCreation(obs Observation, reached Reached, age, grace time.Duration) (j Judged, passed bool) {
	switch {
	case !reached.Started && age >= l.Start && len(obs.Pods) == 0:
		return Judged{Ending: pkgmodel.WorkerEndingStartTimeout,
			Text: fmt.Sprintf("%s after the Job was created, the Job had no pod: %s", inMinutes(l.Start), noPodReason)}, true
	case !reached.Started && age >= l.Start:
		return Judged{Ending: pkgmodel.WorkerEndingStartTimeout,
			Text: fmt.Sprintf("no container of the pod had started %s after the Job was created", inMinutes(l.Start))}, true
	case age >= l.Deadline+grace:
		return ranPastDeadline("Job", l.Deadline), true
	}
	return Judged{}, false
}

// ranPastDeadline is the judgement of what, a pod or a Job, that Kubernetes
// did not stop at its deadline.
func ranPastDeadline(what string, deadline time.Duration) Judged {
	return Judged{Ending: pkgmodel.WorkerEndingDeadlineExceeded,
		Text: fmt.Sprintf("the %s ran past its deadline of %s and Kubernetes had not stopped it", what, deadline)}
}

// noPodReason says what keeps Kubernetes from creating the pod of a Job.
const noPodReason = "a missing Job ServiceAccount, a ResourceQuota, a LimitRange or an admission policy keeps Kubernetes from creating one"

// noMachineReason says why the attempt's pod has no machine: Kubernetes' own
// reason, when it gave one.
func (o Observation) noMachineReason() string {
	if len(o.Pods) == 0 {
		return "the Job has no pod: " + noPodReason
	}
	for _, p := range o.Pods {
		if p.NoMachineReason != "" {
			return p.NoMachineReason
		}
	}
	return "Kubernetes has not said why"
}

// inMinutes is d as a person sets it: "60 minutes", "1 minute"; a d of no whole
// number of minutes is written as Go does ("1m30s").
func inMinutes(d time.Duration) string {
	switch {
	case d%time.Minute != 0:
		return d.String()
	case d == time.Minute:
		return "1 minute"
	default:
		return fmt.Sprintf("%d minutes", d/time.Minute)
	}
}
