package run

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/run-controller/domain/topology"
	"github.com/google/uuid"
)

// StallAfter is how long a run with no attempt in flight may go without
// progress before run-controller fails it as stalled. Every legitimate wait has its own
// clock, so such a run is left behind by a defect in run-controller; the value is not
// an operator setting.
const StallAfter = 5 * time.Minute

// StallAfterFailedGrant is how long a run may go without progress while the
// grant of a waiting task of it fails before run-controller fails the run as stalled
// without that grant (FailStalledWithoutGrants). A grant that fails on every
// try, which only a defect in run-controller causes, would otherwise keep the run
// active and every task queued behind its waiting task waiting for ever; a
// run idle for less is left for the next pass to grant again, so a grant that
// failed on a transient error is retried.
const StallAfterFailedGrant = 2 * StallAfter

// TaskDefaults are the install's settings for the tasks run-controller plans: the
// retry budget stamped on each task when its run is created, and the timeout
// of a task whose node declares none.
type TaskDefaults struct {
	MaxRetries int32
	Timeout    time.Duration
}

// TaskTimeout is how long the container of an attempt of the task at node may
// run: the node's declared timeout, else the install's default.
func TaskTimeout(node topology.Node, d TaskDefaults) time.Duration {
	timeout, _ := EffectiveTimeout(node.TimeoutSeconds, d)
	return timeout
}

// EffectiveTimeout resolves a node's task timeout from the seconds it
// declares, nil when it declares none: the declared timeout, else the
// install's default. declared reports whether the node declares one, even
// when it equals the default.
func EffectiveTimeout(declaredSeconds *int, d TaskDefaults) (timeout time.Duration, declared bool) {
	if declaredSeconds != nil {
		return time.Duration(*declaredSeconds) * time.Second, true
	}
	return d.Timeout, false
}

// Retryable reports whether a failed attempt of class may be followed by
// another while its task has retries left. A task's own failure, a resource
// kill, a platform loss and a start error can pass on the next try; a timeout
// would take as long again, and an invalid dispatch can never run or its Job can
// get no more memory, so neither is retried.
func Retryable(class model.FailureClass) bool {
	switch class {
	case model.FailureClassTask, model.FailureClassResource, model.FailureClassInfra, model.FailureClassStart:
		return true
	}
	return false
}

// UsesRetryBudget reports whether a failed attempt of reason counts against
// its task's retry budget. A failure caused by an outage on continuo's own
// side (control_plane_unavailable) does not, because the customer did nothing
// wrong; every other failure does. Each retry of such a failure waits for its
// own start-by time, so even a long outage never retries in a tight loop.
func UsesRetryBudget(reason model.FailureReason) bool {
	return reason != model.FailureReasonControlPlaneUnavailable
}

// RetriesUsed counts the failures among reasons, the failure reasons of a
// task's failed attempts, that use its retry budget (UsesRetryBudget).
func RetriesUsed(reasons []model.FailureReason) int32 {
	var used int32
	for _, r := range reasons {
		if UsesRetryBudget(r) {
			used++
		}
	}
	return used
}

// MemoryKills counts the failures among reasons, the failure reasons of a task's
// failed attempts, that were kills at the attempt's memory limit (oom_killed).
// The task's next attempt gets twice the memory for each. An eviction is none:
// the machine ran out, not the attempt.
func MemoryKills(reasons []model.FailureReason) int32 {
	var kills int32
	for _, r := range reasons {
		if r == model.FailureReasonOOMKilled {
			kills++
		}
	}
	return kills
}

// NextCheckAfter is how long run-controller waits, from now, before it asks
// execution-controller about an attempt in status s that has already been
// asked about checksSent times. An attempt still dispatched is asked about
// after 5 minutes, then 10, 20, 40 and every 60; an acknowledged one after 30
// minutes of silence, and every 30 after that. A final attempt is never asked
// about.
func NextCheckAfter(s AttemptStatus, checksSent int) time.Duration {
	switch s {
	case AttemptDispatched:
		// 5 minutes doubled once per question sent, at most an hour.
		return min(5*time.Minute<<min(checksSent, 4), time.Hour)
	case AttemptQueued, AttemptRunning:
		return 30 * time.Minute
	}
	return 0
}

// NextStopCheckAfter is how long run-controller waits, from now, before it re-sends
// the cancel of a run for an attempt it asked to stop and has re-sent the
// cancel for checksSent times: 5 minutes, then 10, 20, 40 and every 60,
// whatever status the attempt last reported.
func NextStopCheckAfter(checksSent int) time.Duration {
	// 5 minutes doubled once per re-send, at most an hour.
	return min(5*time.Minute<<min(checksSent, 4), time.Hour)
}

// AttemptReport is what execution-controller reported of one attempt of a
// task: its status and every fact known of it so far. Status is queued,
// running, succeeded, failed or stopped; a failed report carries its
// FailureReason. JobCreatedAt and PodHasMachineAt are when the attempt's Job
// was created and when its pod got its machine, and PodName and MachineName name
// the two. MemoryLimitBytes is the memory limit of its main container.
// MainContainerStartedAt, CodeStartedAt and RuntimeExitedAt are when the
// node's main container started, when its runtime handed over to the node's code
// and when the runtime exited, as the pod told them. These five moments are in
// continuo's server time. NodeTelemetry is what the rest of the attempt's node
// telemetry adds up to, carried by the report of how the attempt ended. A nil fact
// is one the report does not carry.
type AttemptReport struct {
	TaskID                 uuid.UUID
	Attempt                int32
	JobName                string
	Status                 AttemptStatus
	QueuedAt               *time.Time
	JobCreatedAt           *time.Time
	PodHasMachineAt        *time.Time
	PodName                *string
	MachineName            *string
	MemoryLimitBytes       *int64
	MainContainerStartedAt *time.Time
	CodeStartedAt          *time.Time
	RuntimeExitedAt        *time.Time
	NodeTelemetry          *model.NodeTelemetry
	StartedAt              *time.Time
	FinishedAt             *time.Time
	ExecutionSeconds       *float64
	ExitCode               *int32
	FailureReason          model.FailureReason
	ErrorMessage           *string
	LogS3Key               *string
	RunResultsURI          *string
	ParseCache             *string
	ParseCacheReason       *string
	// DependentsCheck is what the dependents check of a seed's load found in the
	// warehouse; nil when no dependents check ran.
	DependentsCheck *seedreload.Findings
}

// Apply applies rep to the attempt by rank. A report that ranks higher than
// the attempt's status moves the status; one of equal rank on an attempt that
// has not ended (the usual answer to a question about a long attempt) moves
// nothing but its facts and its next check. A report of lower rank, and any
// report for an attempt that has ended, changes nothing: a report carries
// everything known of the attempt when it was written, so a late one tells
// nothing the attempt does not hold. applied reports whether the attempt took
// the report, changed whether its status moved. An applied report copies every
// fact it carries; a fact it omits keeps its stored value. Its node telemetry
// adds to what the attempt keeps (AttemptTelemetry), and is dropped on an
// attempt that keeps none.
func (a *Attempt) Apply(rep AttemptReport) (applied, changed bool) {
	if a.Status.IsFinal() || rep.Status.Rank() < a.Status.Rank() {
		return false, false
	}
	changed = a.Advance(rep.Status)
	a.copyFacts(rep)
	a.NextCheckIn = NextCheckAfter(a.Status, 0)
	return true, changed
}

func (a *Attempt) copyFacts(rep AttemptReport) {
	if rep.QueuedAt != nil {
		a.QueuedAt = rep.QueuedAt
	}
	if rep.StartedAt != nil {
		a.StartedAt = rep.StartedAt
	}
	if rep.FinishedAt != nil {
		a.FinishedAt = rep.FinishedAt
	}
	if a.Telemetry != nil {
		telemetry := a.Telemetry.with(rep)
		a.Telemetry = &telemetry
	}
	if rep.ExecutionSeconds != nil {
		a.ExecutionSeconds = rep.ExecutionSeconds
	}
	if rep.ExitCode != nil {
		a.ExitCode = rep.ExitCode
	}
	if rep.ErrorMessage != nil {
		a.ErrorMessage = rep.ErrorMessage
	}
	if rep.LogS3Key != nil {
		a.LogS3Key = rep.LogS3Key
	}
	if rep.RunResultsURI != nil {
		a.RunResultsURI = rep.RunResultsURI
	}
	if rep.ParseCache != nil {
		a.ParseCache = rep.ParseCache
	}
	if rep.ParseCacheReason != nil {
		a.ParseCacheReason = rep.ParseCacheReason
	}
	if rep.DependentsCheck != nil {
		a.DependentsCheck = rep.DependentsCheck
	}
	if rep.JobName != "" {
		a.JobName = rep.JobName
	}
	if rep.FailureReason != "" {
		reason, class := string(rep.FailureReason), string(rep.FailureReason.Class())
		a.FailureReason, a.FailureClass = &reason, &class
	}
}
