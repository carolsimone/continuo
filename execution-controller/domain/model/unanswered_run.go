package model

import (
	"fmt"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// UnansweredRunCheckInterval is how often every execution-controller
// instance looks for unanswered Runs that are due to fail.
const UnansweredRunCheckInterval = 5 * time.Second

// UnansweredRunJudgedLate is how far past its due time (the start-by time
// plus workerprotocol.UnansweredRunMargin) an unanswered Run may be judged
// and still be judged on time: six checks. A judgement later than this means
// no instance was looking when the Run was due (execution-controller or
// Postgres was down), so continuo cannot tell whether the worker could have
// been reached.
const UnansweredRunJudgedLate = 6 * UnansweredRunCheckInterval

// UnansweredRun is an attempt handed to the worker whose Run the worker has
// not answered: it neither accepted the Run (created or adopted its Job) nor
// sent an exit record of it. Worker is the worker's connection as its lease
// row shows it when the Run is judged.
type UnansweredRun struct {
	Deployment *Deployment
	Worker     WorkerReach
}

// WorkerReach is what the worker's lease row shows of its connection.
type WorkerReach struct {
	// Connected is true while an execution-controller instance holds the
	// worker's lease and its validity has not run out; ConnectedSince is
	// when that connection took the lease.
	Connected      bool
	ConnectedSince time.Time
	// LeaseRanOut is true when an instance still holds the lease but did not
	// renew it in time: that instance stopped, or lost Postgres, without
	// closing the worker's connection.
	LeaseRanOut bool
	// OfflineSince is since when the worker has had no working connection:
	// since its connection closed, else since its lease ran out.
	OfflineSince time.Time
}

// couldNotDeliver opens the message of a control_plane_unavailable failure.
const couldNotDeliver = "continuo could not deliver the Run in time; it runs again"

// Judge decides, at now, whether the unanswered Run is due to fail, and the
// reason and message it fails with. It is due once
// workerprotocol.UnansweredRunMargin has passed since its start-by time.
// It fails control_plane_unavailable when continuo's own side kept the Run
// from the worker: the judgement comes later than UnansweredRunJudgedLate
// (execution-controller or Postgres was down when the Run was due), the
// worker has been connected since before the start-by time (no instance sent
// the Run while it could), or an instance still holds the worker's lease
// without renewing it (it stopped without closing the connection). Otherwise
// the worker had no connection when the Run was due, and it fails
// worker_offline. An attempt with no start-by time is never due.
func (u UnansweredRun) Judge(now time.Time) (reason pkgmodel.FailureReason, message string, due bool) {
	startBy := u.Deployment.StartBy()
	if startBy == nil {
		return "", "", false
	}
	dueAt := startBy.Add(workerprotocol.UnansweredRunMargin)
	if now.Before(dueAt) {
		return "", "", false
	}
	w := u.Worker
	switch late := now.Sub(dueAt); {
	case late > UnansweredRunJudgedLate:
		return pkgmodel.FailureReasonControlPlaneUnavailable, fmt.Sprintf(
			"%s (execution-controller judged the Run %s after it was due: execution-controller or Postgres was down)",
			couldNotDeliver, late.Round(time.Second)), true
	case w.Connected && !w.ConnectedSince.After(*startBy):
		return pkgmodel.FailureReasonControlPlaneUnavailable, fmt.Sprintf(
			"%s (the worker was connected since %s, but no execution-controller instance sent the Run)",
			couldNotDeliver, stamp(w.ConnectedSince)), true
	case w.LeaseRanOut:
		return pkgmodel.FailureReasonControlPlaneUnavailable, fmt.Sprintf(
			"%s (the execution-controller instance that held the worker's connection stopped renewing it at %s)",
			couldNotDeliver, stamp(w.OfflineSince)), true
	case w.Connected:
		return pkgmodel.FailureReasonWorkerOffline, fmt.Sprintf("worker offline until %s, after the Run's start-by time %s",
			stamp(w.ConnectedSince), stamp(*startBy)), true
	}
	return pkgmodel.FailureReasonWorkerOffline, "worker offline since " + stamp(w.OfflineSince), true
}

// stamp writes t as the messages of an unanswered Run show it.
func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339) }

// WithdrawalReasonOf is the reason an unsent Run intent is withdrawn for when
// its attempt fails unanswered for reason.
func WithdrawalReasonOf(reason pkgmodel.FailureReason) pkgmodel.IntentWithdrawalReason {
	if reason == pkgmodel.FailureReasonControlPlaneUnavailable {
		return pkgmodel.IntentWithdrawalReasonControlPlaneUnavailable
	}
	return pkgmodel.IntentWithdrawalReasonWorkerOffline
}

// FailUnanswered records that the attempt's Run went unanswered and fails it
// for reason, with message: the worker neither accepted the Run nor sent an
// exit record of it. The caller settles it (Classify, then the report).
func (d *Deployment) FailUnanswered(reason pkgmodel.FailureReason, message string) error {
	if !d.AwaitsWorkerAcceptance() || d.worker.exitDigest != "" {
		return fmt.Errorf("deployment %s in status %q has no Run that awaits the worker's answer", d.id, d.status)
	}
	d.Observe(AttemptFacts{Reason: reason, Message: message})
	return nil
}
