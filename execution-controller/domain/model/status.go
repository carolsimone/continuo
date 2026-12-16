package model

import "slices"

// Status is the lifecycle state of a Deployment. A deployment waits in
// pending (or blocked, for a candidate node whose in-set upstreams have not all
// succeeded) for as long as it takes. It holds Job capacity while
// reserved, starting, running or terminating, and ends done (its attempt
// ended, or was stopped before it could start), failed (it could not be deployed) or skipped (an in-set upstream
// failed). reserved is not a waiting state: it lasts from the claim that took
// Job capacity to the launch that hands the deployment to the worker.
type Status string

const (
	StatusPending Status = "pending"
	StatusBlocked Status = "blocked"
	// StatusGated is a release check leg's row waiting for its candidate
	// schema: it holds no Job capacity until the schema Job succeeds.
	StatusGated Status = "gated"
	// StatusReserved holds Job capacity; the deployment is not handed to the
	// worker yet.
	StatusReserved Status = "reserved"
	// StatusStarting holds Job capacity; the deployment is handed to the
	// worker, which may create its Job until its start-by time.
	StatusStarting Status = "starting"
	// StatusRunning holds Job capacity; the Job's main container started.
	StatusRunning Status = "running"
	// StatusTerminating holds Job capacity; a stop of the attempt was asked
	// for, and its worker answers once no pod of it can run.
	StatusTerminating Status = "terminating"
	// StatusDone holds no Job capacity: the attempt ended and its outcome is recorded.
	StatusDone    Status = "done"
	StatusFailed  Status = "failed"
	StatusSkipped Status = "skipped"
)

// AllStatuses lists every status a deployment can have. The migration's CHECK
// constraint on deployments.status must list exactly these
// (TestExecutionSchemaMatchesContract).
func AllStatuses() []Status {
	return []Status{StatusPending, StatusBlocked, StatusGated, StatusReserved, StatusStarting,
		StatusRunning, StatusTerminating, StatusDone, StatusFailed, StatusSkipped}
}

// InFlightStatuses lists the statuses that hold Job capacity; the claim counts
// a seed load and its dependents drop, both in flight, as one Job
// (repository.AdmissionRepository.HeldByTenant). Queries bind this set; the deployments trigger and in-flight index repeat it and are
// pinned to it by TestExecutionSchemaMatchesContract.
func InFlightStatuses() []Status {
	return []Status{StatusReserved, StatusStarting, StatusRunning, StatusTerminating}
}

// InFlight reports whether a deployment in this status holds Job capacity.
func (s Status) InFlight() bool { return slices.Contains(InFlightStatuses(), s) }

// transitions is the deployment state machine: for each status, the statuses
// a deployment may move to. A status with no entry is terminal.
//
//	pending     → reserved                   the claim takes Job capacity
//	pending     → done                       the attempt was stopped before its claim
//	blocked     → pending | skipped          in-set upstreams succeeded | one failed
//	gated       → pending | blocked          the candidate schema exists: the row
//	                                         queues as it would have without the gate
//	gated       → skipped                    the candidate schema could not be created
//	reserved    → starting                   handed to the worker
//	reserved    → pending                    no worker could take it yet, or a stale
//	                                         reservation, gives the capacity back
//	reserved    → failed                     the deployment cannot be deployed
//	reserved    → done                       the attempt was stopped before it was
//	                                         handed to the worker
//	starting    → running                    the main container started
//	starting    → terminating                a stop was asked for
//	starting    → done                       the attempt ended before it was seen running
//	running     → terminating | done         a stop was asked for | the attempt ended
//	terminating → done                       no pod of the attempt can run
var transitions = map[Status][]Status{
	StatusPending:     {StatusReserved, StatusDone},
	StatusBlocked:     {StatusPending, StatusSkipped},
	StatusGated:       {StatusPending, StatusBlocked, StatusSkipped},
	StatusReserved:    {StatusStarting, StatusPending, StatusFailed, StatusDone},
	StatusStarting:    {StatusRunning, StatusTerminating, StatusDone},
	StatusRunning:     {StatusTerminating, StatusDone},
	StatusTerminating: {StatusDone},
}

// Ended reports whether a deployment in this status has ended: the state
// machine moves it nowhere (done, failed or skipped).
func (s Status) Ended() bool {
	_, moves := transitions[s]
	return !moves
}

// CanMove reports whether the state machine allows a deployment in from to
// move to to.
func CanMove(from, to Status) bool { return slices.Contains(transitions[from], to) }

// StatusStrings converts statuses to the text values the deployments table
// stores, for binding as a query parameter.
func StatusStrings(ss []Status) []string {
	out := make([]string, len(ss))
	for i, s := range ss {
		out[i] = string(s)
	}
	return out
}
