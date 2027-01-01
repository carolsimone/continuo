package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// dbt writes a query down when it sends it, so its log has the queries in their
// order. The times in it can say otherwise, such as when the machine set its clock
// back a little between two queries. So a query of dbt keeps its place in the last
// send.
func TestTheLastSendLeavesTheQueriesOfDbtInTheOrderOfItsLog(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 20*ms, 5*ms, "insert into orders select 1", "INSERT 0 1")
	dbt.write()
	dbt.query("MainThread", 18*ms, 1*ms, "commit", "COMMIT")

	last := dbt.end()

	assert.Equal(t, []string{
		"1 INSERT at 20ms for 5ms, 1 rows, before the code start",
		"2 COMMIT at 18ms for 1ms, before the code start",
	}, last.queries(t, dbt.started))
}

// The last send tells when the node's code started, how the time splits up and
// what each query did. dbt runs each of its nodes on a thread, and the code starts
// with the node dbt takes first, also when dbt executes the other one first. The two
// threads wait from 60 ms to 110 ms here, 50 ms of warehouse time for 80 ms of
// queries.
func TestTheLastSendTellsWhatDbtDidWithTheTime(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 10*ms, 20*ms, "select * from pg_tables", "SELECT 4")
	dbt.event("NodeStart", "Thread-1 (worker)", 40*ms)
	dbt.event("NodeStart", "Thread-2 (worker)", 45*ms)
	dbt.event("NodeExecuting", "Thread-2 (worker)", 50*ms)
	dbt.event("NodeExecuting", "Thread-1 (worker)", 55*ms)
	dbt.query("Thread-1 (worker)", 60*ms, 40*ms, "create table orders as (select 1)", "SELECT 3")
	dbt.query("Thread-2 (worker)", 70*ms, 40*ms, "create table customers as (select 1)", "SELECT 5")
	dbt.query("Thread-1 (worker)", 115*ms, 5*ms, "commit", "COMMIT")
	dbt.event("CommandCompleted", "MainThread", 150*ms)

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"code start at 40ms",
		"runtime start 20ms",
		"warehouse time 75ms",
		"runtime work 55ms",
		"COMMIT: 1 queries, 5ms",
		"CREATE: 2 queries, 80ms, 8 rows",
		"SELECT: 1 queries, 20ms, 4 rows",
		"1 SELECT at 10ms for 20ms, 4 rows, before the code start",
		"2 CREATE at 60ms for 40ms, 3 rows",
		"3 CREATE at 70ms for 40ms, 5 rows",
		"4 COMMIT at 115ms for 5ms",
	}, dbt.told(last))
}

// The template of a model is the node's code, and dbt turns it into SQL before it
// executes the node. So a query the template sends is the model's, and the time dbt
// works on the template is runtime work.
func TestAQueryOfAModelsTemplateIsTheModels(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 10*ms, 20*ms, "select * from pg_tables", "SELECT 4")
	dbt.event("NodeStart", "Thread-1 (worker)", 40*ms)
	dbt.event("NodeCompiling", "Thread-1 (worker)", 42*ms)
	dbt.query("Thread-1 (worker)", 50*ms, 10*ms, "select count(*) from orders", "SELECT 1")
	dbt.event("NodeExecuting", "Thread-1 (worker)", 75*ms)
	dbt.query("Thread-1 (worker)", 80*ms, 30*ms, "create table totals as (select 3)", "SELECT 1")
	dbt.event("CommandCompleted", "MainThread", 130*ms)

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"code start at 40ms",
		"runtime start 20ms",
		"warehouse time 60ms",
		"runtime work 50ms",
		"CREATE: 1 queries, 30ms, 1 rows",
		"SELECT: 2 queries, 30ms, 5 rows",
		"1 SELECT at 10ms for 20ms, 4 rows, before the code start",
		"2 SELECT at 50ms for 10ms, 1 rows",
		"3 CREATE at 80ms for 30ms, 1 rows",
	}, dbt.told(last))
}

// A node can fail while dbt turns its template into SQL, here because a query of the
// template fails. Its code has started, so it has runtime work, and the query is the
// model's.
func TestANodeThatFailsInItsTemplateHasStarted(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 10*ms, 10*ms, "select * from pg_tables", "SELECT 4")
	dbt.event("NodeStart", "Thread-1 (worker)", 30*ms)
	dbt.event("NodeCompiling", "Thread-1 (worker)", 32*ms)
	dbt.send("Thread-1 (worker)", 35*ms, "select count(*) from no_such_table")
	dbt.event("Rollback", "Thread-1 (worker)", 40*ms)
	dbt.event("CommandCompleted", "MainThread", 60*ms)

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"code start at 30ms",
		"runtime start 20ms",
		"warehouse time 15ms",
		"runtime work 25ms",
		"SELECT: 2 queries, 15ms, 4 rows",
		"1 SELECT at 10ms for 10ms, 4 rows, before the code start",
		"2 SELECT at 35ms for 5ms, failed",
	}, dbt.told(last))
}

// dbt can fail before it takes a node, such as when it cannot read the project. Then
// every query came before the node's code started, and there is no runtime work.
func TestWithoutACodeStartEveryQueryCameBeforeIt(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 10*ms, 20*ms, "select 1", "SELECT 1")
	dbt.query("MainThread", 40*ms, 10*ms, "select 2", "SELECT 1")
	dbt.event("MainEncounteredError", "MainThread", 60*ms)

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"runtime start 30ms",
		"warehouse time 30ms",
		"SELECT: 2 queries, 30ms, 2 rows",
		"1 SELECT at 10ms for 20ms, 1 rows, before the code start",
		"2 SELECT at 40ms for 10ms, 1 rows, before the code start",
	}, dbt.told(last))
}

// The kind is the first keyword of a query, after the comments dbt and the
// node put before it. dbt can also put its own comment last, or leave it out.
// Any other word is OTHER, so no piece of a query gets out as its kind. Of a
// long query only the first 64 KiB are kept.
func TestTheKindOfAQueryIsItsFirstKeyword(t *testing.T) {
	t.Parallel()
	queries := []struct{ sql, kind string }{
		{"select 1", "SELECT"},
		{`/* {"app": "dbt", "node_id": "model.shop.orders"} */` + "\n\n  \n    Insert into orders values (1)", "INSERT"},
		{"-- the orders of the shop\r\n-- by day\n\tupdate orders set id = 1", "UPDATE"},
		{"/* one *//* two */ -- three\ndelete from orders", "DELETE"},
		{"/*/ select 1 */ merge into orders", "MERGE"},
		{"drop table orders\n" + `/* {"app": "dbt"} */`, "DROP"},
		{"with orders as (select 1) select * from orders", "WITH"},
		{"(select 1) union all (select 2)", "SELECT"},
		{";commit;", "COMMIT"},
		{"BEGIN", "BEGIN"},
		{"optimize orders", "OTHER"},
		{"selection from orders", "OTHER"},
		{"select_all", "OTHER"},
		{"'private' select", "OTHER"},
		{"/* never closed select 1", "OTHER"},
		{"-- nothing but a comment", "OTHER"},
		{"/* " + strings.Repeat("x", 64_000) + " */ select 1", "SELECT"},
		{"/* " + strings.Repeat("x", 66_000) + " */ select 1", "OTHER"},
		{"", "OTHER"},
	}
	dbt := startDbt(t)
	var want []string
	for i, q := range queries {
		at := time.Duration(i+1) * 2 * ms
		dbt.query("MainThread", at, ms, q.sql, "OK")
		want = append(want, fmt.Sprintf("%d %s at %s for 1ms, before the code start", i+1, q.kind, at))
	}

	assert.Equal(t, want, dbt.end().queries(t, dbt.started))
}

// Each engine's adapter for dbt writes the number of rows its own way, or none.
func TestTheRowsOfAQueryAreInTheTextOfItsAnswer(t *testing.T) {
	t.Parallel()
	answers := []struct{ status, rows string }{
		{"SELECT 5", ", 5 rows"},
		{"INSERT 0 12", ", 12 rows"},
		{"INSERT 0 0", ", 0 rows"},
		{"CREATE TABLE", ""},
		{"INSERT (1_234_567 rows)", ", 1234567 rows"},
		{"CREATE TABLE (3 rows)", ", 3 rows"},
		{"SUCCESS", ""},
		{"OK 7", ", 7 rows"},
		{"OK", ""},
		{"", ""},
	}
	dbt := startDbt(t)
	var want []string
	for i, a := range answers {
		at := time.Duration(i+1) * 2 * ms
		dbt.query("MainThread", at, ms, "select 1", a.status)
		want = append(want, fmt.Sprintf("%d SELECT at %s for 1ms%s, before the code start", i+1, at, a.rows))
	}

	assert.Equal(t, want, dbt.end().queries(t, dbt.started))
}

// Older versions of dbt round the time of a query to whole seconds. The time
// between its two events is the better one then.
func TestATimeInWholeSecondsGivesWayToTheTimeBetweenTheEvents(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.send("MainThread", 10*ms, "select 1")
	dbt.answer("MainThread", 30*ms, 0, "SELECT 1")
	dbt.send("MainThread", 40*ms, "select 2")
	dbt.answer("MainThread", 640*ms, 1, "SELECT 1")

	assert.Equal(t, []string{
		"1 SELECT at 10ms for 20ms, 1 rows, before the code start",
		"2 SELECT at 40ms for 600ms, 1 rows, before the code start",
	}, dbt.end().queries(t, dbt.started))
}

// dbt writes no event for a query that failed. It ends at the next event dbt
// writes only when the thread waits for no answer any more. An event of another
// thread says nothing of it, unless dbt itself has started again. An answer to a
// query that is not in the log counts for nothing.
func TestAQueryWithoutAnAnswerFailedWhenDbtGoesOn(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	events := []string{"Rollback", "ConnectionClosed", "ConnectionLeftOpen", "ConnectionUsed"}
	for i, name := range events {
		at := time.Duration(i) * 10 * ms
		dbt.send("Thread-1", at+1*ms, "select 1")
		dbt.event(name, "Thread-2", at+3*ms)
		dbt.event(name, "Thread-1", at+5*ms)
	}
	dbt.send("Thread-1", 41*ms, "select 1")
	dbt.sql("Thread-1", 45*ms, "select 1")
	dbt.answer("Thread-1", 47*ms, 0.001, "SELECT 1")
	dbt.answer("Thread-2", 49*ms, 0.001, "SELECT 1")
	dbt.send("Thread-1", 51*ms, "select 1")
	dbt.version(55*ms, "=1.12.8")

	last := dbt.end()

	assert.Equal(t, []string{
		"1 SELECT at 1ms for 4ms, failed, before the code start",
		"2 SELECT at 11ms for 4ms, failed, before the code start",
		"3 SELECT at 21ms for 4ms, failed, before the code start",
		"4 SELECT at 31ms for 4ms, failed, before the code start",
		"5 SELECT at 41ms for 4ms, failed, before the code start",
		"6 SELECT at 45ms for 1ms, 1 rows, before the code start",
		"7 SELECT at 51ms for 4ms, failed, before the code start",
	}, last.queries(t, dbt.started))
	assert.Equal(t, []string{"SELECT: 7 queries, 25ms, 1 rows"}, last.totals(t))
}

// While a query waits dbt can open the connection for it, and try either of the
// two again. The query goes on.
func TestWhatDbtWritesWhileAQueryWaitsDoesNotEndIt(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.send("Thread-1", 1*ms, "select 1")
	dbt.event("NewConnectionOpening", "Thread-1", 2*ms)
	dbt.event("AdapterEventDebug", "Thread-1", 3*ms)
	dbt.event("BehaviorChangeEvent", "Thread-1", 4*ms)
	dbt.answer("Thread-1", 21*ms, 0.02, "SELECT 1")

	assert.Equal(t, []string{"1 SELECT at 1ms for 20ms, 1 rows, before the code start"}, dbt.end().queries(t, dbt.started))
}

// A send while the node runs has the numbers so far. A query that still waits
// is warehouse time already, but no query that ended. When dbt exits while it
// waits, it ends there, as failed.
func TestARunningNodeSendsItsNumbersSoFar(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("MainThread", 10*ms, 20*ms, "select 1", "SELECT 4")
	dbt.write()
	starting := dbt.firstWith(1)
	dbt.event("NodeStart", "Thread-1", 1100*ms)
	dbt.send("Thread-1", 1200*ms, "create table orders as (select 1)")
	dbt.write()
	working := dbt.port.first(func(s *sent) bool { return s.split(t).work != nil })
	last := dbt.end()

	split := starting.split(t)
	assert.Equal(t, 20*ms, *split.warehouse)
	assert.Nil(t, split.work, "the node's code has not started")
	assert.Equal(t, []string{"1 SELECT at 10ms for 20ms, 4 rows, before the code start"}, starting.queries(t, dbt.started))

	split = working.split(t)
	assert.Equal(t, "1.08s", short(*split.start))
	assert.Equal(t, "100ms", short(*split.work))
	assert.InDelta(t, 20*ms+working.length(t)-1200*ms, *split.warehouse, float64(time.Microsecond))
	assert.NotContains(t, working.positions(t), int64(2))
	assert.Equal(t, []string{"SELECT: 1 queries, 20ms, 4 rows"}, working.totals(t))

	split = last.split(t)
	assert.Equal(t, "1.08s", short(*split.start))
	assert.Equal(t, "100ms", short(*split.work))
	runtime, queries := last.allSpans(t)
	require.Len(t, queries, 2)
	assert.Equal(t, runtime.GetEndTimeUnixNano(), queries[1].GetEndTimeUnixNano())
	waited := short(lengthOf(queries[1]))
	assert.Equal(t, []string{
		"1 SELECT at 10ms for 20ms, 4 rows, before the code start",
		"2 CREATE at 1.2s for " + waited + ", failed",
	}, last.queries(t, dbt.started))
	assert.Equal(t, []string{"CREATE: 1 queries, " + waited, "SELECT: 1 queries, 20ms, 4 rows"}, last.totals(t))
}

// A send while a query waits for its answer names that query. Of several, it
// names the one that has waited longest. The last send names none, because no
// query waits once dbt has exited.
func TestASendNamesTheQueryThatHasWaitedLongest(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	naming := func(query string) *sent {
		return dbt.port.first(func(s *sent) bool { return s.waiting(t, dbt.started) == query })
	}
	dbt.send("MainThread", 10*ms, "select 1")
	dbt.write()
	naming("1 SELECT since 10ms")
	dbt.answer("MainThread", 1100*ms, 1.09, "SELECT 1")
	dbt.event("NodeStart", "Thread-1", 1110*ms)
	dbt.send("Thread-2", 1120*ms, "insert into orders select 1")
	dbt.send("Thread-1", 1130*ms, "create table customers as (select 1)")
	dbt.write()
	naming("2 INSERT since 1.12s")
	dbt.answer("Thread-2", 2200*ms, 1.08, "INSERT 0 1")
	dbt.write()
	naming("3 CREATE since 1.13s")
	dbt.answer("Thread-1", 3200*ms, 2.07, "SELECT 1")
	dbt.write()
	assert.Empty(t, dbt.firstWith(3).waiting(t, dbt.started), "every query is answered")
	dbt.send("Thread-1", 3300*ms, "commit")
	dbt.write()
	naming("4 COMMIT since 3.3s")

	assert.Empty(t, dbt.end().waiting(t, dbt.started))
}

// While the node runs, each query is in one send, and a send lists those that ended
// since the one before. A worker that did not take a send may have restarted and lost
// the queries it had, so the next send lists all of them again and says that its list
// is whole, until the worker took one. The last send has all of them too, and a query
// has the same id in every send.
func TestAfterASendTheWorkerDidNotTakeTheNextOneListsEveryQueryAgain(t *testing.T) {
	t.Parallel()
	// The worker refuses a send that ends with the second query, and does not
	// answer one that ends with the third.
	last := func(s *sent) int64 { return slices.Max(append(s.positions(t), 0)) }
	dbt := startDbt(t, func(port *telemetryPort) {
		port.status = func(s *sent) int {
			switch {
			case s.path != nodetelemetry.PortTracesPath:
			case last(s) == 2:
				return 503
			case last(s) == 3:
				s.hang()
			}
			return 200
		}
	})
	for position := range int64(5) {
		dbt.query("Thread-1", time.Duration(position+1)*10*ms, 5*ms, "select 1", "SELECT 1")
		dbt.write()
		dbt.firstWith(position + 1)
	}
	dbt.end()

	type list struct {
		positions []int64
		whole     bool
	}
	ids := map[int64][]byte{}
	var taken, others []list
	for _, s := range dbt.port.to(nodetelemetry.PortTracesPath) {
		_, queries := s.allSpans(t)
		for _, q := range queries {
			position := positionOf(q)
			if ids[position] == nil {
				ids[position] = q.GetSpanId()
			}
			assert.Equal(t, ids[position], q.GetSpanId(), "query %d", position)
		}
		switch sent := (list{s.positions(t), s.hasWholeList(t)}); last(s) {
		case 0:
		case 2, 3:
			others = append(others, sent)
		default:
			taken = append(taken, sent)
		}
	}
	assert.Len(t, ids, 5)
	assert.Equal(t, []list{{[]int64{1}, false}, {[]int64{1, 2, 3, 4}, true}, {[]int64{5}, false}, {[]int64{1, 2, 3, 4, 5}, true}}, taken)
	assert.Equal(t, list{[]int64{2}, false}, others[0])
	assert.Equal(t, list{[]int64{1, 2, 3}, true}, others[len(others)-1])
}

// A worker can restart and miss no whole send: it comes back between the two requests
// of one, or before the next one goes out. The pod sees the first by the request that
// failed and the second by the connection that is gone, and lists every query again.
func TestAWorkerThatMayHaveRestartedGetsEveryQueryAgain(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		cgroupV1 bool
		restart  func(port *telemetryPort, refuseMetrics *atomic.Bool)
	}{
		"between the two requests of a send": {
			restart: func(_ *telemetryPort, refuseMetrics *atomic.Bool) { refuseMetrics.Store(true) },
		},
		"between two sends": {
			restart: func(port *telemetryPort, _ *atomic.Bool) { port.closeConnections() },
		},
		"between two sends without metrics": {
			cgroupV1: true,
			restart:  func(port *telemetryPort, _ *atomic.Bool) { port.closeConnections() },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var refuseMetrics atomic.Bool
			dbt := startDbt(t, func(port *telemetryPort) {
				port.status = func(s *sent) int {
					if s.path == nodetelemetry.PortMetricsPath && refuseMetrics.Load() {
						return 503
					}
					return 200
				}
			})
			if c.cgroupV1 {
				require.NoError(t, os.RemoveAll(filepath.Join(dbt.pod.dir, cgroupForTest)))
			}
			dbt.query("Thread-1", 10*ms, 5*ms, "select 1", "SELECT 1")
			dbt.write()
			assert.False(t, dbt.firstWith(1).hasWholeList(t))
			time.Sleep(200 * ms) // The worker's answer is there, and the next send is not due yet.

			c.restart(dbt.port, &refuseMetrics)
			again := dbt.port.first(func(s *sent) bool { return s.hasWholeList(t) })

			assert.Equal(t, []int64{1}, again.positions(t))
			assert.False(t, again.isLast(t))
			refuseMetrics.Store(false)
			dbt.end()
		})
	}
}

// A send has the slowest 300 queries, in the order dbt sent them, and of two
// that took as long the earlier one. The totals count every query.
func TestASendHasTheSlowest300QueriesAndTheTotalsOfAll(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	position := 0
	for _, part := range []struct {
		queries int
		took    time.Duration
	}{{200, 10 * time.Microsecond}, {100, 30 * time.Microsecond}, {400, 20 * time.Microsecond}, {100, 30 * time.Microsecond}, {200, 10 * time.Microsecond}} {
		for range part.queries {
			position++
			dbt.query("Thread-1", time.Duration(position)*50*time.Microsecond, part.took, "select 1", "SELECT 2")
		}
	}
	var want []int64
	for _, part := range [][2]int64{{201, 400}, {701, 800}} {
		for position := part[0]; position <= part[1]; position++ {
			want = append(want, position)
		}
	}
	dbt.write()
	running := dbt.firstWith(want[0])
	last := dbt.end()

	for _, s := range []*sent{running, last} {
		assert.Equal(t, want, s.positions(t))
		assert.Equal(t, []string{"SELECT: 1000 queries, 18ms, 2000 rows"}, s.totals(t))
		assert.Equal(t, 18*ms, s.split(t).warehouse.Round(10*time.Microsecond))
	}
}

// dbt renames its log when it is full and goes on in a new one, at any time
// and more than once between two sends. No query is lost.
func TestALogThatDbtRenamesLosesNoQuery(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		renames int
		// read is whether the log was read before dbt renamed it.
		read bool
	}{
		"once":                        {1, true},
		"twice":                       {2, true},
		"five times":                  {5, true},
		"once before the first read":  {1, false},
		"twice before the first read": {2, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dbt := startDbt(t)
			var want []string
			query := func() {
				at := time.Duration(len(want)+1) * 2 * ms
				dbt.query("Thread-1", at, ms, "select 1", "OK")
				want = append(want, fmt.Sprintf("%d SELECT at %s for 1ms, before the code start", len(want)+1, at))
			}
			query()
			dbt.write()
			if c.read {
				dbt.firstWith(1)
			}
			for range c.renames {
				query()
				dbt.write()
				dbt.rename()
				query()
				dbt.write()
			}

			assert.Equal(t, want, dbt.end().queries(t, dbt.started))
		})
	}
}

// A line is read once dbt has written all of it.
func TestALineIsReadOnceItIsWhole(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.query("Thread-1", 2*ms, 1*ms, "select 1", "SELECT 1")
	lines := dbt.lines()
	half := bytes.IndexByte(lines, '\n') + 20

	dbt.append(lines[:half])
	dbt.port.first(func(s *sent) bool { return s.split(t).warehouse != nil })
	dbt.append(lines[half:])
	last := dbt.end()

	assert.Equal(t, []string{"1 SELECT at 2ms for 1ms, 1 rows, before the code start"}, last.queries(t, dbt.started))
}

// dbt writes the SQL of a query twice into its line, so a line can have many
// megabytes. Such a query counts like any other, also while other threads send
// theirs. A long line that is no query's makes none, such as the one with the SQL
// of a query that failed.
func TestAQueryWithLongSQLCountsLikeAnyOther(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	long := strings.Repeat("\"é\" \\\n", 200_000)
	dbt.event("ConnectionUsed", "Thread-1", 10*ms)
	dbt.event("ConnectionUsed", "Thread-2", 11*ms)
	dbt.sql("Thread-2", 12*ms, "delete from '"+long+"'")
	dbt.sql("Thread-1", 13*ms, "insert into '"+long+"'")
	dbt.add(dbtEvent{name: "AdapterEventDebug", thread: "Thread-2", at: 15 * ms, data: map[string]any{"base_msg": long}})
	dbt.event("Rollback", "Thread-2", 20*ms)
	dbt.answer("Thread-1", 40*ms, 0.025, "INSERT 0 6")
	dbt.query("Thread-2", 50*ms, 1*ms, "commit", "COMMIT")

	last := dbt.end()

	assert.Equal(t, []string{
		"1 DELETE at 12ms for 8ms, failed, before the code start",
		"2 INSERT at 13ms for 25ms, 6 rows, before the code start",
		"3 COMMIT at 50ms for 1ms, before the code start",
	}, last.queries(t, dbt.started))
	assert.Equal(t, []string{"COMMIT: 1 queries, 1ms", "DELETE: 1 queries, 8ms", "INSERT: 1 queries, 25ms, 6 rows"}, last.totals(t))
}

// A node's command can run a dbt v2 beside dbt v1. Some releases of dbt 1.12 can
// even start one themselves, which reads the project for them and writes into the
// same log. dbt v2 writes the event of a query once the query has ended, and none
// for its answer, so what it writes counts for nothing, also before dbt v1 starts.
// What dbt v1 writes counts, also after that.
func TestWhatDbtV2WritesBesideDbtV1CountsForNothing(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	v1, v2, nextV1 := dbt.pid, 9, 10
	dbt.events[0].at = 5 * ms // dbt v1 starts.
	dbt.pid = v2
	dbt.version(1*ms, "=2.0.15")
	dbt.sql("Thread-1", 2*ms, "insert into orders values (0)")
	dbt.pid = v1
	dbt.send("Thread-1", 10*ms, "select 1")
	dbt.pid = v2
	dbt.version(12*ms, "=2.0.15")
	dbt.event("NodeStart", "Thread-1", 13*ms)
	dbt.sql("Thread-1", 14*ms, "insert into orders values (1)")
	dbt.pid = v1
	dbt.answer("Thread-1", 21*ms, 0.01, "SELECT 1")
	dbt.query("Thread-1", 30*ms, 5*ms, "commit", "COMMIT")
	dbt.pid = nextV1
	dbt.version(40*ms, "=1.12.8")
	dbt.pid = v2
	dbt.sql("Thread-1", 41*ms, "insert into orders values (2)")
	dbt.pid = nextV1
	dbt.query("Thread-1", 50*ms, 5*ms, "select 2", "SELECT 2")
	dbt.event("CommandCompleted", "MainThread", 60*ms)

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"runtime start 40ms",
		"warehouse time 20ms",
		"COMMIT: 1 queries, 5ms",
		"SELECT: 2 queries, 15ms, 3 rows",
		"1 SELECT at 10ms for 10ms, 1 rows, before the code start",
		"2 COMMIT at 30ms for 5ms, before the code start",
		"3 SELECT at 50ms for 5ms, 2 rows, before the code start",
	}, dbt.told(last))
}

// The machine's clock, whose times dbt writes, can run a little ahead of the one
// mask counts with. So the node's code can seem to start after dbt exited.
func TestACodeStartAfterTheExitLeavesNoRuntimeWork(t *testing.T) {
	t.Parallel()
	dbt := startDbt(t)
	dbt.event("NodeStart", "Thread-1", time.Minute)
	dbt.append(dbt.lines())
	dbt.until = 0

	last := dbt.end()

	split := last.split(t)
	assert.InDelta(t, last.length(t), *split.start, float64(time.Microsecond))
	assert.Zero(t, *split.work)
}
