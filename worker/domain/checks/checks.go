// Package checks is the worker's model of its checks: the last result of
// each (a word of the worker_check vocabulary), and which failed ones keep the
// worker from taking work.
//
// Five are start-up checks (StartUp): the worker's Kubernetes permissions, the
// images its Jobs run, the warehouse logins it maps, the room its namespace
// quota leaves and the Job network policy. Each keeps the worker from taking
// work until every start-up check has passed at once since the worker started
// (Board.Proven); after that a failed one is reported and the worker keeps
// taking work. The customer's pause, the customer's bucket, the file folder,
// the policy file, the maximum Job size and the clock keep the worker from
// taking work whenever they fail. The node telemetry check never keeps it from
// work. A start-up check the worker's settings switch off (Off) never runs and
// never keeps it from work either.
package checks

import (
	"maps"
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// NotCheckedYet is the problem of a check that has not run yet.
const NotCheckedYet = "not checked yet"

// Result is the last result of one check.
type Result struct {
	Check model.WorkerCheck
	// Passed is true when the check passed the last time it ran.
	Passed bool
	// Problem says why the check failed, or why it has not run yet; empty
	// when it passed.
	Problem string
	// CheckedAt is when the check last ended, zero until it ran once.
	CheckedAt time.Time
	// Running is true while the check runs.
	Running bool
	// Off is true for a check the worker's settings switch off: it never
	// runs and never keeps the worker from taking work, and Problem says
	// why it is off.
	Off bool
}

// Pass is the result of check c that passed at at.
func Pass(c model.WorkerCheck, at time.Time) Result {
	return Result{Check: c, Passed: true, CheckedAt: at}
}

// Fail is the result of check c that failed at at for problem.
func Fail(c model.WorkerCheck, problem string, at time.Time) Result {
	return Result{Check: c, Problem: problem, CheckedAt: at}
}

// Off is the result of check c, which the worker's settings switch off for
// reason.
func Off(c model.WorkerCheck, reason string) Result {
	return Result{Check: c, Off: true, Problem: reason}
}

// Failed reports whether the check failed the last time it ran, or has not
// run yet; a check that is off never fails.
func (r Result) Failed() bool {
	return !r.Passed && !r.Off
}

// PolicyFile is the result of the policy file check: passed when the worker
// holds a policy file it can follow (problem nil), failed naming problem
// otherwise. The file is checked whenever the worker reads it, so the result
// carries no time.
func PolicyFile(problem error) Result {
	if problem != nil {
		return Fail(model.WorkerCheckPolicyFile, problem.Error(), time.Time{})
	}
	return Pass(model.WorkerCheckPolicyFile, time.Time{})
}

// MaxJobSize is the result of the maximum Job size check: passed while the
// worker knows the most a team may ask for (problem nil), failed naming problem
// otherwise. The worker watches the setting rather than runs it, so the result
// carries no time. The problem is bounded like every check's.
func MaxJobSize(problem error) Result {
	if problem != nil {
		return Fail(model.WorkerCheckMaxJobSize, bounded(problem.Error(), maxProblemBytes), time.Time{})
	}
	return Pass(model.WorkerCheckMaxJobSize, time.Time{})
}

// Pause is the result of the pause check: passed while the customer has not
// paused the worker (problem nil), failed naming problem otherwise: the
// customer paused it, or the worker cannot tell whether they did. The worker
// watches the switch rather than runs it, so the result carries no time. The
// problem is bounded like every check's.
func Pause(problem error) Result {
	if problem != nil {
		return Fail(model.WorkerCheckPause, bounded(problem.Error(), maxProblemBytes), time.Time{})
	}
	return Pass(model.WorkerCheckPause, time.Time{})
}

// StartUpChecks are the start-up checks, in vocabulary order.
func StartUpChecks() []model.WorkerCheck {
	return []model.WorkerCheck{model.WorkerCheckKubernetesPermissions, model.WorkerCheckImages,
		model.WorkerCheckWarehouse, model.WorkerCheckQuota, model.WorkerCheckNetworkPolicy}
}

// StartUp reports whether c is a start-up check: one that keeps the worker
// from taking work only until every start-up check has passed at once.
func StartUp(c model.WorkerCheck) bool { return slices.Contains(StartUpChecks(), c) }

// Board holds the last result of each start-up check, and whether every one
// of them that is not off has passed at once since the worker started. Its
// zero value holds no check; NewBoard holds each start-up check, not checked
// yet, or off.
type Board struct {
	results map[model.WorkerCheck]Result
	proven  bool
}

// NewBoard returns a board of every start-up check, none checked yet, with
// each result of off, a check the worker's settings switch off (Off), in
// place of its check.
func NewBoard(off ...Result) Board {
	b := Board{results: map[model.WorkerCheck]Result{}}
	for _, c := range StartUpChecks() {
		b.results[c] = Result{Check: c, Problem: NotCheckedYet}
	}
	for _, r := range off {
		if r.Off && StartUp(r.Check) {
			b.results[r.Check] = r
		}
	}
	return b
}

// ProvenBoard returns a board that holds no check and is proven: a worker
// given no start-up checks takes work as their results allow.
func ProvenBoard() Board { return Board{results: map[model.WorkerCheck]Result{}, proven: true} }

// Clone returns a copy of b that shares nothing with it.
func (b Board) Clone() Board {
	out := Board{results: make(map[model.WorkerCheck]Result, len(b.results)), proven: b.proven}
	maps.Copy(out.results, b.results)
	return out
}

// Begin notes that check c runs; its last result stays until it ends.
func (b *Board) Begin(c model.WorkerCheck) {
	r := b.results[c]
	r.Check, r.Running = c, true
	b.results[c] = r
}

// End notes the result r of a check that ended. Once every start-up check of
// the board that is not off passed and none runs, the board is proven for
// good: a check that runs again keeps its last result, which proves nothing
// until it ends.
func (b *Board) End(r Result) {
	r.Running = false
	b.results[r.Check] = r
	if b.proven {
		return
	}
	for _, res := range b.results {
		if !res.Off && (!res.Passed || res.Running) {
			return
		}
	}
	b.proven = true
}

// Proven reports whether every start-up check that is not off has passed at
// once since the worker started: from then on a failed start-up check no
// longer keeps the worker from taking work.
func (b Board) Proven() bool { return b.proven }

// Result returns the last result of check c on the board, and false when the
// board holds no such check.
func (b Board) Result(c model.WorkerCheck) (Result, bool) {
	r, ok := b.results[c]
	return r, ok
}

// Results are the board's results, in vocabulary order.
func (b Board) Results() []Result {
	out := make([]Result, 0, len(b.results))
	for _, c := range model.WorkerChecks() {
		if r, ok := b.results[c]; ok {
			out = append(out, r)
		}
	}
	return out
}

// Failed returns the checks of the board whose last result failed, or that
// have not run yet, in vocabulary order; a check that is off is none of them.
func (b Board) Failed() []model.WorkerCheck {
	var out []model.WorkerCheck
	for _, r := range b.Results() {
		if r.Failed() {
			out = append(out, r.Check)
		}
	}
	return out
}

// Report is what the worker says about its checks: whether it takes work,
// the first check that keeps it from taking work (in vocabulary order; the
// zero Result while it is ready), and the last result of each check.
type Report struct {
	Ready   bool
	Blocker Result
	Results []Result
}

// Judge returns the report of the start-up checks of board beside others, the
// results of the checks that keep the worker from taking work whenever they
// fail (the pause, the customer's bucket, the file folder, the policy file, the
// maximum Job size and the clock) and of the node telemetry check, which never
// keeps it from work: its blocker is the one Blocker names, and Results lists
// every result in vocabulary order.
func Judge(board Board, others ...Result) Report {
	all := append(board.Results(), others...)
	ordered := make([]Result, 0, len(all))
	for _, c := range model.WorkerChecks() {
		for _, r := range all {
			if r.Check == c {
				ordered = append(ordered, r)
			}
		}
	}
	blocker, blocked := Blocker(board, others...)
	return Report{Ready: !blocked, Blocker: blocker, Results: ordered}
}

// Blocker returns the first check, in vocabulary order, that keeps the worker
// from taking work, and false while none does: a failed start-up check of
// board while board is not proven, or a failed check among others; a check
// that is off never does, and neither does the node telemetry check. It
// allocates nothing, as the attempt owner judges every Run with it.
func Blocker(board Board, others ...Result) (Result, bool) {
	blocks := func(r Result) bool {
		return r.Failed() && r.Check != model.WorkerCheckNodeTelemetry && (!board.proven || !StartUp(r.Check))
	}
	for _, c := range model.WorkerChecks() {
		if r, ok := board.results[c]; ok && blocks(r) {
			return r, true
		}
		for _, r := range others {
			if r.Check == c && blocks(r) {
				return r, true
			}
		}
	}
	return Result{}, false
}

// RefusalText is the text of a not_ready refusal while r keeps the worker
// from taking work: "worker not ready, check warehouse failed: <problem>", or,
// for a check that has not ended a run yet, "worker not ready, check
// warehouse has not run to its end yet". The pause is the customer's decision,
// not a check that failed: "worker not ready: paused by the customer (...)".
func RefusalText(r Result) string {
	if r.Check == model.WorkerCheckPause {
		return "worker not ready: " + r.Problem
	}
	if r.CheckedAt.IsZero() && r.Problem == NotCheckedYet {
		return "worker not ready, check " + string(r.Check) + " has not run to its end yet"
	}
	return "worker not ready, check " + string(r.Check) + " failed: " + r.Problem
}
