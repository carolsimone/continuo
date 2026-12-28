package telemetry

import (
	"cmp"
	"crypto/rand"
	"slices"
	"time"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// breakdown is what the files of the node's runtime tell of the attempt so far:
// when the node's code started, and its queries. Every time in it is counted
// from when mask started.
type breakdown struct {
	// runtime is the node's runtime, and empty until one of its files says which
	// it is. There is no breakdown until then.
	runtime string
	// codeStart is when the node's code started, once codeStarted.
	codeStart   time.Duration
	codeStarted bool
	// count is how many queries the runtime told of. A runtime tells of a query when
	// it sends it, but version 0.22.0 of the Python runtime once it has ended.
	count int64
	// waiting are the queries without an answer yet, by what the runtime tells them
	// apart: dbt by the thread that waits, and the Python runtime by the query's
	// trace id.
	waiting map[string]*query
	// toldAtEnd says that the runtime told of a query only once it had ended.
	toldAtEnd bool
	// exited says that the runtime has exited, so no more queries come.
	exited bool
	// waited has the time each query that ended was waiting.
	waited periods
	// totals adds up the queries that ended, by their kind.
	totals map[string]*total
	// slowest are the slowest queries that ended, and unsent the slowest of
	// those that were in no send the worker took.
	slowest, unsent queries
}

// query is one query the node's runtime sent to the warehouse.
type query struct {
	// spanID is the same in every send, so the worker counts the query once.
	spanID []byte
	// position is the query's place among all of the attempt's, from 1, in the
	// order in which the runtime told of them: the order they were sent, or the
	// order they ended until a runtime that told of them only then exits.
	position int64
	kind     string
	// table is empty when the runtime names none.
	table       string
	sent, ended time.Duration
	// rows is nil when the warehouse reported no number of rows.
	rows   *int64
	failed bool
}

func (q *query) time() time.Duration { return q.ended - q.sent }

// total is the queries of one kind, added up.
type total struct {
	count int64
	time  time.Duration
	// rows is nil when the warehouse reported no number of rows for any.
	rows *int64
}

// startCode notes that the node's code started at at. A runtime that runs
// several nodes starts the code of each, and the first one counts.
func (b *breakdown) startCode(at time.Duration) {
	if !b.codeStarted {
		b.codeStart, b.codeStarted = at, true
	}
}

// number makes q the attempt's next query.
func (b *breakdown) number(q *query) {
	b.count++
	q.position, q.spanID = b.count, make([]byte, 8)
	_, _ = rand.Read(q.spanID)
}

// send notes that the runtime sent q, and waits for it under key. A query that
// still waited under key has failed.
func (b *breakdown) send(key string, q *query) {
	b.fail(key, q.sent)
	if b.waiting == nil {
		b.waiting = map[string]*query{}
	}
	b.number(q)
	b.waiting[key] = q
}

// answer notes that the query that waits under key, if any, was answered at at,
// with the rows the warehouse reported, and that the runtime says it took took.
func (b *breakdown) answer(key string, at, took time.Duration, rows *int64) {
	q := b.waiting[key]
	if q == nil {
		return
	}
	if took%time.Second != 0 {
		// A runtime can round took to whole seconds, as older versions of dbt do.
		// The time from the query to its answer is the better one then.
		at = q.sent + took
	}
	b.end(key, at, rows)
}

// endAfter notes that the query that waits under key ended took after it was sent,
// with the rows the warehouse reported and whether it failed. It reports whether a
// query waits there.
func (b *breakdown) endAfter(key string, took time.Duration, rows *int64, failed bool) bool {
	q := b.waiting[key]
	if q == nil {
		return false
	}
	q.failed = failed
	b.end(key, q.sent+took, rows)
	return true
}

// fail notes that the query that waits under key, if any, ended without an answer
// at at.
func (b *breakdown) fail(key string, at time.Duration) {
	if q := b.waiting[key]; q != nil {
		q.failed = true
		b.end(key, at, nil)
	}
}

// failAll notes that every query that still waits ended without an answer at
// at.
func (b *breakdown) failAll(at time.Duration) {
	for key := range b.waiting {
		b.fail(key, at)
	}
}

// exit notes that the runtime exited at at. No more queries come, though a process
// it started can still write.
func (b *breakdown) exit(at time.Duration) {
	if b.exited {
		return
	}
	b.exited = true
	b.failAll(at)
	if b.toldAtEnd {
		b.numberBySent()
	}
}

// numberBySent gives each query its place in the order they were sent. A runtime
// that writes a query down when it sends it has given it that place, and there it
// stays. Version 0.22.0 of the Python runtime writes one down once it has ended.
func (b *breakdown) numberBySent() {
	slices.SortFunc(b.slowest, func(a, b *query) int {
		return cmp.Or(cmp.Compare(a.sent, b.sent), cmp.Compare(a.position, b.position))
	})
	var last int64
	for _, q := range b.slowest {
		// Queries sent at the same moment have places next to each other.
		last = max(last, b.waited.before(q.sent)) + 1
		q.position = last
	}
}

// end notes that the query that waits under key ended at at, with the rows the
// warehouse reported.
func (b *breakdown) end(key string, at time.Duration, rows *int64) {
	q := b.waiting[key]
	delete(b.waiting, key)
	q.rows = rows
	b.add(q, at)
}

// addEnded counts q, which ended at at and of which the runtime did not tell
// before.
func (b *breakdown) addEnded(q *query, at time.Duration) {
	b.toldAtEnd = true
	b.number(q)
	b.add(q, at)
}

// add counts q, which ended at at.
func (b *breakdown) add(q *query, at time.Duration) {
	q.ended = max(at, q.sent)
	b.waited = b.waited.with(period{q.sent, q.ended})
	b.slowest, b.unsent = b.slowest.with(q), b.unsent.with(q)

	if b.totals == nil {
		b.totals = map[string]*total{}
	}
	t := b.totals[q.kind]
	if t == nil {
		t = &total{}
		b.totals[q.kind] = t
	}
	t.count++
	t.time += q.time()
	if q.rows != nil {
		if t.rows == nil {
			t.rows = new(int64)
		}
		*t.rows += *q.rows
	}
}

// longestWaiting is the query that has waited longest for its answer, and nil
// when none waits.
func (b *breakdown) longestWaiting() *query {
	var longest *query
	for _, q := range b.waiting {
		if longest == nil || cmp.Or(cmp.Compare(q.sent, longest.sent), cmp.Compare(q.position, longest.position)) < 0 {
			longest = q
		}
	}
	return longest
}

// split is how the time from when mask started to end splits up. warehouse is
// the time in which at least one query was waiting. start is the rest of the time
// before the node's code started, and work the rest after it. While the code has
// not started, all of the rest is start.
func (b *breakdown) split(end time.Duration) (start, warehouse, work time.Duration) {
	codeStart := end
	if b.codeStarted {
		// The clock the runtime reads can run a little ahead of the one end is from.
		codeStart = min(b.codeStart, end)
	}
	before, after := b.warehouse(0, codeStart), b.warehouse(codeStart, end)
	return codeStart - before, before + after, end - codeStart - after
}

// warehouse is the time between from and to in which at least one query was
// waiting. One without an answer yet waits until to.
func (b *breakdown) warehouse(from, to time.Duration) time.Duration {
	waiting := to
	for _, q := range b.waiting {
		waiting = min(waiting, max(from, q.sent))
	}
	return b.waited.within(from, waiting) + to - waiting
}

// queries are queries that ended, the slowest ones when there are many.
type queries []*query

// with returns the queries and q. It leaves out fast ones when there are far
// more than a send can have, so that a list does not grow with the attempt.
func (l queries) with(q *query) queries {
	if l = append(l, q); len(l) > 2*nodetelemetry.PortQueryLimit {
		return l.forSend()
	}
	return l
}

// forSend are the queries of one send: at most as many as it can have, the
// slowest ones, in the order of their positions.
func (l queries) forSend() queries {
	byPosition := func(a, b *query) int { return cmp.Compare(a.position, b.position) }
	slices.SortFunc(l, func(a, b *query) int {
		return cmp.Or(cmp.Compare(b.time(), a.time()), byPosition(a, b))
	})
	l = l[:min(len(l), nodetelemetry.PortQueryLimit)]
	slices.SortFunc(l, byPosition)
	return l
}

// periods are stretches of time, in the order they start. They can overlap.
type periods []period

type period struct{ from, to time.Duration }

// with returns the periods and q.
func (p periods) with(q period) periods {
	place := len(p)
	for place > 0 && p[place-1].from > q.from {
		place--
	}
	return slices.Insert(p, place, q)
}

// before is how many of the periods start before at.
func (p periods) before(at time.Duration) int64 {
	n, _ := slices.BinarySearchFunc(p, at, func(q period, at time.Duration) int { return cmp.Compare(q.from, at) })
	return int64(n)
}

// within is how much of the time between from and to is in the periods. Time
// that several share counts once.
func (p periods) within(from, to time.Duration) time.Duration {
	var sum time.Duration
	for _, q := range p {
		if start, end := max(q.from, from), min(q.to, to); start < end {
			sum += end - start
			from = end
		}
	}
	return sum
}
