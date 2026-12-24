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
	// sentCount is how many queries the runtime sent.
	sentCount int64
	// waiting are the queries without an answer yet, by the thread of the
	// runtime that waits for it.
	waiting map[string]*query
	// waited is the time in which one of the queries that ended was waiting.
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
	// position is the query's place among all of the attempt's, from 1.
	position    int64
	kind        string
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

// send notes that thread sent a query of the kind at at. A query it still
// waited for has failed.
func (b *breakdown) send(thread, kind string, at time.Duration) {
	b.fail(thread, at)
	b.sentCount++
	q := &query{spanID: make([]byte, 8), position: b.sentCount, kind: kind, sent: at}
	_, _ = rand.Read(q.spanID)
	if b.waiting == nil {
		b.waiting = map[string]*query{}
	}
	b.waiting[thread] = q
}

// answer notes that the query thread waits for, if any, was answered at at, with
// the rows the warehouse reported, and that the runtime says it took took.
func (b *breakdown) answer(thread string, at, took time.Duration, rows *int64) {
	q := b.waiting[thread]
	if q == nil {
		return
	}
	if took%time.Second != 0 {
		// A runtime can round took to whole seconds, as older versions of dbt do.
		// The time from the query to its answer is the better one then.
		at = q.sent + took
	}
	b.end(thread, at, rows)
}

// fail notes that the query thread waits for, if any, ended without an answer
// at at.
func (b *breakdown) fail(thread string, at time.Duration) {
	if q := b.waiting[thread]; q != nil {
		q.failed = true
		b.end(thread, at, nil)
	}
}

// failAll notes that every query that still waits ended without an answer at
// at.
func (b *breakdown) failAll(at time.Duration) {
	for thread := range b.waiting {
		b.fail(thread, at)
	}
}

// end notes that the query thread waits for ended at at, with the rows the
// warehouse reported.
func (b *breakdown) end(thread string, at time.Duration, rows *int64) {
	q := b.waiting[thread]
	delete(b.waiting, thread)
	q.ended, q.rows = max(at, q.sent), rows
	b.waited = b.waited.with(q.sent, q.ended)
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
	if rows != nil {
		if t.rows == nil {
			t.rows = new(int64)
		}
		*t.rows += *rows
	}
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
// slowest ones, in the order they were sent.
func (l queries) forSend() queries {
	bySent := func(a, b *query) int { return cmp.Compare(a.position, b.position) }
	slices.SortFunc(l, func(a, b *query) int {
		return cmp.Or(cmp.Compare(b.time(), a.time()), bySent(a, b))
	})
	l = l[:min(len(l), nodetelemetry.PortQueryLimit)]
	slices.SortFunc(l, bySent)
	return l
}

// periods are stretches of time that lie apart, in order.
type periods []period

type period struct{ from, to time.Duration }

// with returns the periods and the time between from and to.
func (p periods) with(from, to time.Duration) periods {
	first := len(p)
	for first > 0 && p[first-1].to >= from {
		first--
	}
	last := first
	for last < len(p) && p[last].from <= to {
		from, to = min(from, p[last].from), max(to, p[last].to)
		last++
	}
	return slices.Replace(p, first, last, period{from, to})
}

// within is how much of the time between from and to is in the periods.
func (p periods) within(from, to time.Duration) time.Duration {
	var sum time.Duration
	for _, q := range p {
		sum += max(0, min(q.to, to)-max(q.from, from))
	}
	return sum
}
