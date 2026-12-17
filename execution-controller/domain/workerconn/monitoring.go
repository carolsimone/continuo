package workerconn

import (
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// ClockOffset is how far a worker's clock is from the database's clock: the
// worker's time minus the database's, in seconds, so a positive offset is a
// worker clock that runs ahead. Known is false until the worker reports one.
type ClockOffset struct {
	Seconds float64
	Known   bool
}

// CheckReport is what a worker reports about itself after Hello, and again
// whenever it changes: its readiness, the first check that keeps it from
// taking work (a worker_check word, empty while it is ready), its clock
// offset, and the last result of each of its checks.
type CheckReport struct {
	Ready       bool
	FailedCheck string
	ClockOffset ClockOffset
	Checks      []CheckResult
}

// CheckResult is the last result of one of a worker's checks, as the worker
// reported it.
type CheckResult struct {
	// Check is a word of the worker_check vocabulary.
	Check model.WorkerCheck
	// Passed is true when the check passed the last time it ran.
	Passed bool
	// Problem says why the check failed, why it has not run yet, or why it
	// is off; empty when it passed.
	Problem string
	// CheckedAt is when the check last ended, zero until it ran once.
	CheckedAt time.Time
	// Running is true while the check runs.
	Running bool
	// Off is true for a check the worker's settings switch off: it never
	// runs and never keeps the worker from taking work.
	Off bool
}

// OneResultPerCheck is results with one result per check: the first the
// worker sent of each word of the worker_check vocabulary, in the order it
// sent them. A word outside the vocabulary and a second result of a check
// are left out, so each check is stored, shown and exported once.
func OneResultPerCheck(results []CheckResult) []CheckResult {
	var out []CheckResult
	seen := map[model.WorkerCheck]bool{}
	for _, r := range results {
		if !r.Check.IsValid() || seen[r.Check] {
			continue
		}
		seen[r.Check] = true
		out = append(out, r)
	}
	return out
}

// DisconnectReason is why a worker's connection ended, as the
// execution-controller instance that held it saw it.
type DisconnectReason string

const (
	// DisconnectMissedHeartbeats: no message arrived for the silence limit
	// (three heartbeat intervals).
	DisconnectMissedHeartbeats DisconnectReason = "missed_heartbeats"
	// DisconnectWorkerClosed: the worker closed the connection.
	DisconnectWorkerClosed DisconnectReason = "worker_closed"
	// DisconnectShutdown: the instance asked the worker to leave because it
	// shuts down, or stopped while the connection was open.
	DisconnectShutdown DisconnectReason = "shutdown"
	// DisconnectConnectionMaxAge: the instance asked the worker to leave
	// because the connection reached its maximum age.
	DisconnectConnectionMaxAge DisconnectReason = "connection_max_age"
	// DisconnectWorkerRemoved: the worker was removed, so its lease was not
	// renewed and its connection closed.
	DisconnectWorkerRemoved DisconnectReason = "worker_removed"
	// DisconnectStoppedReading: the worker left too many messages unread, so
	// the instance closed the connection.
	DisconnectStoppedReading DisconnectReason = "stopped_reading"
	// DisconnectReplaced: the worker connected again while this connection
	// still held its lease, and this connection sent nothing more: it broke
	// without the instance seeing it close.
	DisconnectReplaced DisconnectReason = "replaced"
	// DisconnectError: the connection failed on the network or in gRPC.
	DisconnectError DisconnectReason = "error"
	// NoDisconnect is a connection whose end counts no disconnect: the older
	// connection of a takeover (two processes held the worker's key, counted
	// as a takeover), and a connection that ended before Welcome (the worker
	// counts it as a failed connection). It is no reason a connection ends
	// for, so DisconnectReasons leaves it out.
	NoDisconnect DisconnectReason = ""
)

var disconnectReasons = []DisconnectReason{
	DisconnectMissedHeartbeats, DisconnectWorkerClosed, DisconnectShutdown, DisconnectConnectionMaxAge,
	DisconnectWorkerRemoved, DisconnectStoppedReading, DisconnectReplaced, DisconnectError,
}

// DisconnectReasons returns every reason a connection ends for, each once.
func DisconnectReasons() []DisconnectReason { return slices.Clone(disconnectReasons) }

// DisconnectReasonOfLeave is why a connection that got Leave for reason ends,
// whether the worker closes it or the instance closes it after the leave
// grace.
func DisconnectReasonOfLeave(reason model.WorkerLeaveReason) DisconnectReason {
	if reason == model.WorkerLeaveReasonConnectionMaxAge {
		return DisconnectConnectionMaxAge
	}
	return DisconnectShutdown
}

// OfflineSpellBounds are the upper bounds, in seconds, of the buckets an
// offline spell is counted in: from a reconnect's second to a day. A spell
// longer than the last bound counts only in the total.
var OfflineSpellBounds = []float64{1, 5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 86400}

// OfflineBucket is one stored bucket of a worker's offline spells: how many
// spells ended no longer than UpperBound seconds (and longer than the bucket
// below), and their summed length in seconds.
type OfflineBucket struct {
	UpperBound float64
	Spells     uint64
	Seconds    float64
}

// Histogram is a cumulative histogram: how many observations there are, their
// sum, and per upper bound how many were no larger than it.
type Histogram struct {
	Count      uint64
	Sum        float64
	Cumulative map[float64]uint64
}

// OfflineHistogram adds stored buckets up into a cumulative histogram over
// bounds (ascending). A stored bucket counts at the smallest bound not below
// its own and at every bound above; one above every bound counts only in the
// total.
func OfflineHistogram(buckets []OfflineBucket, bounds []float64) Histogram {
	h := Histogram{Cumulative: make(map[float64]uint64, len(bounds))}
	for _, b := range bounds {
		h.Cumulative[b] = 0
	}
	for _, s := range buckets {
		h.Count += s.Spells
		h.Sum += s.Seconds
		for _, b := range bounds {
			if s.UpperBound <= b {
				h.Cumulative[b] += s.Spells
			}
		}
	}
	return h
}

// Status is a worker's connection as the database holds it, for the
// workers' metrics and the worker page.
type Status struct {
	Identity
	// Connected is true while a connection holds the lease and the lease is
	// still valid by the database's clock.
	Connected bool
	// Instance holds the connection; empty while none does.
	Instance string
	// ConnectedSince is when the current or last connection took the lease,
	// and DisconnectedSince when the instance holding it saw it close (zero
	// while a connection holds it, and when the instance stopped renewing it
	// without seeing it close).
	ConnectedSince    time.Time
	DisconnectedSince time.Time
	FromAddress       string
	Version           string
	// RenewedAt is when the lease was last taken or renewed; zero for a lease
	// taken before execution-controller recorded it.
	RenewedAt time.Time
	// CheckReport is the readiness and clock offset the worker last
	// reported.
	CheckReport
	Takeovers uint64
	// Disconnects counts the connections that ended, by reason; a reason
	// with none is absent.
	Disconnects map[DisconnectReason]uint64
	// Refusals counts the attempts the worker refused (an exit record whose
	// ending is refused), by the worker_refusal word of the rule; a rule with none is absent.
	Refusals map[model.WorkerRefusal]uint64
	// OfflineSpells are the stored buckets of the worker's offline spells.
	OfflineSpells []OfflineBucket
}

// LeaseAge is how long ago, at the database's time now, the lease was last
// taken or renewed; ok is false when that is not recorded.
func (s Status) LeaseAge(now time.Time) (age time.Duration, ok bool) {
	if s.RenewedAt.IsZero() {
		return 0, false
	}
	return now.Sub(s.RenewedAt), true
}
