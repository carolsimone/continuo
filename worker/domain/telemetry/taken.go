package telemetry

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// MaxQueries is how many queries the query list of an attempt has at most. When
// there are more, it has the slowest, and the totals count them all.
const MaxQueries = 300

// SlowestWithin is the query list queries with only the slowest ones, whose
// costs together are at most budget. The first one that does not fit is left out
// with every faster one.
func SlowestWithin(queries []model.ListedQuery, budget int, cost func(model.ListedQuery) int) []model.ListedQuery {
	slowest := slices.SortedStableFunc(slices.Values(queries), slowestFirst)
	fit := slices.IndexFunc(slowest, func(q model.ListedQuery) bool {
		budget -= cost(q)
		return budget < 0
	})
	if fit < 0 {
		return queries
	}
	return slices.SortedStableFunc(slices.Values(slowest[:fit]), byPosition)
}

// slowestFirst orders queries by their time, the slowest first. Of two that took
// as long, the one with the earlier position comes first.
func slowestFirst(a, b model.ListedQuery) int {
	return cmp.Or(cmp.Compare(b.Time, a.Time), cmp.Compare(a.Position, b.Position))
}

// byPosition orders queries by their positions.
func byPosition(a, b model.ListedQuery) int { return cmp.Compare(a.Position, b.Position) }

// between is the time from from to to, in whole microseconds. It is 0 when one of
// them is missing and when to is before from.
func between(from, to time.Time) time.Duration {
	if from.IsZero() || to.IsZero() {
		return 0
	}
	return max(0, to.Sub(from)).Round(time.Microsecond)
}

// listed is q for the query list of an attempt whose main container started at
// started.
func (q Query) listed(started time.Time) model.ListedQuery {
	return model.ListedQuery{Position: q.Position, Kind: q.Kind, Table: q.Table, Rows: q.Rows, Failed: q.Failed, BeforeCodeStart: q.BeforeCodeStart,
		SentAfter: between(started, q.Sent), Time: between(q.Sent, q.Ended)}
}

// Taken is what the worker keeps of one attempt's node telemetry while its pod
// sends it. The zero value has taken nothing of an attempt the worker has followed
// since it created its Job.
type Taken struct {
	// pod is the first pod that sent, and all numbers are of that one.
	pod   string
	usage Usage
	// runtime is the newest one, and nil until a pod sent one.
	runtime *Runtime
	// queries are the slowest queries of every send, by their ID, or the ones of
	// the last send once it was taken.
	queries map[string]model.ListedQuery
	// partial says that queries may lack some of the attempt's: the ones the worker
	// took before it restarted, until a send tells those of the whole attempt.
	partial bool
}

// Resumed is what a worker has taken of an attempt whose Job it found again, as
// after a restart: nothing, while it may have taken queries of the attempt before.
// The pod tells the queries of the whole attempt again once it sees that the worker
// may have restarted, and in its last send. A telemetry process of an earlier version
// tells them again only in its last send.
func Resumed() Taken { return Taken{partial: true} }

// Take adds what r, a request of the pod named pod, tells of the attempt, and
// returns false when it counts for nothing: when another pod sent before this
// one, when a traces request has no runtime, and when it comes after the
// attempt's last send, which has the final numbers. Requests can arrive in
// another order than the pod sent them in, and the same query can come twice.
func (t *Taken) Take(pod string, r Request) bool {
	if t.pod != "" && t.pod != pod {
		return false
	}
	if r.Kind == KindTraces {
		if r.Runtime == nil || t.runtime != nil && t.runtime.LastSend {
			return false
		}
		t.takeRuntime(*r.Runtime, r.Queries)
	}
	t.usage.WorkingSet = later(t.usage.WorkingSet, r.Usage.WorkingSet)
	t.usage.CPUTime = later(t.usage.CPUTime, r.Usage.CPUTime)
	t.usage.MemoryPeak = later(t.usage.MemoryPeak, r.Usage.MemoryPeak)
	t.pod = pod
	return true
}

func (t *Taken) takeRuntime(r Runtime, queries []Query) {
	if t.partial {
		// The totals of a send count every query so far. So one that lists as many as
		// they count has the whole list too, also when it does not say so.
		var ended int64
		for _, totals := range r.Totals {
			ended += totals.Count
		}
		t.partial = !r.LastSend && !r.WholeQueryList && int64(len(queries)) < ended
	}
	if t.runtime == nil || r.LastSend || r.Ended.After(t.runtime.Ended) {
		t.runtime = &r
	}
	// Only the last send takes the place of the queries before it, whose positions are
	// not final with version 0.22.0 of the Python runtime. A whole list adds to them: it can be older than another one the
	// worker has read already.
	if t.queries == nil || r.LastSend {
		t.queries = make(map[string]model.ListedQuery, len(queries))
	}
	for _, q := range queries {
		t.queries[q.ID] = q.listed(r.Started)
	}
	if len(t.queries) > MaxQueries {
		for _, id := range t.sorted(slowestFirst)[MaxQueries:] {
			delete(t.queries, id)
		}
	}
}

// sorted are the IDs of the queries, in the order of the queries.
func (t *Taken) sorted(order func(a, b model.ListedQuery) int) []string {
	return slices.SortedFunc(maps.Keys(t.queries), func(a, b string) int {
		return cmp.Or(order(t.queries[a], t.queries[b]), cmp.Compare(a, b))
	})
}

// later is the one of two readings that was read later, and the one there is
// when the other is missing.
func later[T any](a, b *Reading[T]) *Reading[T] {
	if a == nil || b != nil && b.At.After(a.At) {
		return b
	}
	return a
}

// Final is what the attempt's node telemetry adds up to once its pod ended.
// Without a last send it depends on killedAtOnce, which says that the main
// container was killed before one could come, such as for its memory. What the pod
// told so far then stands. Otherwise the telemetry process stopped while the node
// ran on, and nobody knows what the node did after that: only what the container
// used until then stays.
func (t *Taken) Final(killedAtOnce bool) model.NodeTelemetry {
	if t.runtime == nil || !t.runtime.LastSend && !killedAtOnce {
		return t.used()
	}
	return t.soFar()
}

// Program is the runtime that ran the node, by the attempt's newest send, and empty
// while no send told it.
func (t *Taken) Program() model.NodeRuntime {
	if t.runtime == nil {
		return ""
	}
	return t.runtime.Program
}

// Live is what the attempt's node telemetry tells while its pod runs.
func (t *Taken) Live() model.LiveNumbers {
	out := model.LiveNumbers{Stage: t.stage(), SoFar: t.soFar()}
	if memory := t.usage.WorkingSet; memory != nil {
		out.MemoryBytes = &memory.Value
	}
	if t.runtime != nil && t.runtime.Waiting != nil {
		q := t.runtime.Waiting
		out.Waiting = &model.WaitingQuery{Position: q.Position, Kind: q.Kind, Time: between(q.Sent, t.runtime.Ended)}
	}
	return out
}

// stage is the stage the attempt was in at its newest send.
func (t *Taken) stage() model.AttemptStage {
	switch r := t.runtime; {
	case r != nil && r.LastSend:
		return model.AttemptStageContinuoEnd
	case r == nil || r.Program == "":
		return model.AttemptStageRuntime
	case r.Waiting != nil:
		return model.AttemptStageWarehouseTime
	case r.CodeStarted != nil:
		return model.AttemptStageRuntimeWork
	default:
		return model.AttemptStageRuntimeStart
	}
}

// soFar is what the attempt's node telemetry adds up to by its newest send, in the
// whole microseconds the exit record on the Job has. Its queries are those of
// every send, or none while a restart may have lost some: the others would pass for
// the slowest of the attempt.
func (t *Taken) soFar() model.NodeTelemetry {
	out := t.used()
	if t.runtime == nil || t.runtime.Program == "" {
		return out
	}
	out.RuntimeStart, out.WarehouseTime, out.RuntimeWork = rounded(t.runtime.StartTime), rounded(t.runtime.WarehouseTime), rounded(t.runtime.WorkTime)
	for _, totals := range t.runtime.Totals {
		totals.Time = totals.Time.Round(time.Microsecond)
		out.QueryTotals = append(out.QueryTotals, totals)
	}
	if t.partial {
		return out
	}
	for _, id := range t.sorted(byPosition) {
		out.Queries = append(out.Queries, t.queries[id])
	}
	return out
}

// used is what the main container used so far.
func (t *Taken) used() model.NodeTelemetry {
	var out model.NodeTelemetry
	if used := t.usage.CPUTime; used != nil {
		out.CPUTime = rounded(&used.Value)
	}
	if peak := t.usage.MemoryPeak; peak != nil {
		out.MemoryPeakBytes = &peak.Value
	}
	return out
}

// rounded is d in whole microseconds, and nil when d is.
func rounded(d *time.Duration) *time.Duration {
	if d == nil {
		return nil
	}
	return new(d.Round(time.Microsecond))
}
