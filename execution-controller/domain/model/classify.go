package model

import (
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// Verdict is how an attempt ended: succeeded, stopped on request, or failed
// for Reason.
type Verdict struct {
	Succeeded bool
	// Stopped is true when the attempt was asked to stop and neither succeeded
	// nor failed on its own first; it carries no Reason.
	Stopped bool
	Reason  pkgmodel.FailureReason
}

// reasonOOMKilled is the termination reason Kubernetes gives a container it
// killed for memory.
const reasonOOMKilled = "OOMKilled"

// Classify decides how an attempt that has ended went, from everything
// observed of it. A reason execution-controller already decided stands;
// otherwise the worker's ending word, a memory kill and the exit code are read
// in that order. An attempt whose pods are gone without the main container
// having terminated, and without the Job reporting success, was lost with its
// node. The worker's exit record says whether a stop ended the attempt
// (WorkerStop): one the stop ended is stopped unless a reason was decided
// before the stop, and one that reached its own end first keeps it.
func Classify(f AttemptFacts) Verdict {
	if f.WorkerStop == WorkerStopStopped && f.Reason == "" {
		return Verdict{Stopped: true}
	}
	return classifyObserved(f)
}

// classifyObserved reads the verdict off the facts, ignoring any stop request.
func classifyObserved(f AttemptFacts) Verdict {
	switch {
	case f.Reason != "":
		return Verdict{Reason: f.Reason}
	case f.EndingReason != "":
		return Verdict{Reason: f.EndingReason}
	case f.TerminationReason == reasonOOMKilled:
		return Verdict{Reason: pkgmodel.FailureReasonOOMKilled}
	case f.ExitCode != nil && *f.ExitCode == 0 && f.FailedContainer == "":
		if f.NothingToDo {
			return Verdict{Reason: pkgmodel.FailureReasonDbtNothingToDo}
		}
		return Verdict{Succeeded: true}
	case f.ExitCode != nil:
		return Verdict{Reason: pkgmodel.FailureReasonExitCode}
	case f.JobSucceeded:
		return Verdict{Succeeded: true}
	default:
		return Verdict{Reason: pkgmodel.FailureReasonNodeLost}
	}
}

// FallbackMessage is the message of a failure no container or pod explained:
// a node lost with its pod.
func FallbackMessage(r pkgmodel.FailureReason) string {
	if r == pkgmodel.FailureReasonNodeLost {
		return "the pod was gone before its main container terminated"
	}
	return ""
}
