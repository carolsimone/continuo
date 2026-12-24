package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// The last send tells when the node's code started, how the time splits up and
// what each query did. The Python runtime can send a query before it runs the
// node's script. The script reads from two threads here, which wait from 60 ms to
// 110 ms: 50 ms of warehouse time for 80 ms of queries.
func TestTheLastSendTellsWhatPythonDidWithTheTime(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.query("SELECT", 10*ms, 20*ms, rows(1))
	python.codeStart(40 * ms)
	python.query("SELECT", 60*ms, 40*ms, rows(3))
	python.query("SELECT", 70*ms, 40*ms, rows(5))
	python.query("SELECT", 115*ms, 5*ms, failed)
	python.query("CREATE analytics.orders", 120*ms, 5*ms)
	python.query("INSERT analytics.orders", 130*ms, 10*ms, rows(8))

	last := python.end()

	assert.Equal(t, []string{
		"python",
		"code start at 40ms",
		"runtime start 20ms",
		"warehouse time 90ms",
		"runtime work 30ms",
		"CREATE: 1 queries, 5ms",
		"INSERT: 1 queries, 10ms, 8 rows",
		"SELECT: 4 queries, 105ms, 9 rows",
		"1 SELECT at 10ms for 20ms, 1 rows, before the code start",
		"2 SELECT at 60ms for 40ms, 3 rows",
		"3 SELECT at 70ms for 40ms, 5 rows",
		"4 SELECT at 115ms for 5ms, failed",
		"5 CREATE analytics.orders at 120ms for 5ms",
		"6 INSERT analytics.orders at 130ms for 10ms, 8 rows",
	}, python.told(last))
}

// A script can fail before it runs, such as on a package its image does not have.
// The file is there and empty then, since the runtime sent no query. So no query
// is missing, and all of the time was before the code start.
func TestAPythonNodeThatSentNoQueryHasOnlyItsStart(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.until = 30 * ms

	last := python.end()

	assert.Equal(t, []string{"python", "runtime start 30ms", "warehouse time 0s"}, python.told(last))
}

// A node has one runtime. What another one writes into the folder counts for
// nothing, such as a dbt that the script of a Python node runs.
func TestTheFileOfASecondRuntimeCountsForNothing(t *testing.T) {
	t.Parallel()
	t.Run("dbt in a Python node", func(t *testing.T) {
		t.Parallel()
		python := startPython(t)
		dbt := &dbtNode{runtimeNode: python.beside("dbt.log"), pid: 8}
		dbt.version(5*ms, "=1.12.8")
		dbt.event("NodeExecuting", "Thread-1", 6*ms)
		dbt.query("Thread-1", 10*ms, 10*ms, "drop table orders", "DROP TABLE")
		dbt.write()
		python.codeStart(30 * ms)
		python.query("SELECT", 40*ms, 5*ms, rows(1))

		last := python.end()

		assert.Equal(t, []string{
			"python",
			"code start at 30ms",
			"runtime start 30ms",
			"warehouse time 5ms",
			"runtime work 10ms",
			"SELECT: 1 queries, 5ms, 1 rows",
			"1 SELECT at 40ms for 5ms, 1 rows",
		}, python.told(last))
	})
	t.Run("the Python runtime in a dbt node", func(t *testing.T) {
		t.Parallel()
		dbt := startDbt(t)
		dbt.query("MainThread", 10*ms, 10*ms, "select 1", "SELECT 1")
		dbt.write()
		dbt.firstWith(1)
		python := &pythonNode{runtimeNode: dbt.beside(spansFile)}
		python.codeStart(30 * ms)
		python.query("INSERT analytics.orders", 40*ms, 5*ms, rows(8))
		python.write()
		dbt.until = 50 * ms

		last := dbt.end()

		assert.Equal(t, []string{
			"dbt",
			"runtime start 40ms",
			"warehouse time 10ms",
			"SELECT: 1 queries, 10ms, 1 rows",
			"1 SELECT at 10ms for 10ms, 1 rows, before the code start",
		}, dbt.told(last))
	})
}

// The Python runtime writes no SQL and no message. Even if it did, none would
// get out: mask sends the kinds of the span list, names of tables and numbers. A
// span that is no query counts for nothing.
func TestNoSQLInASpanReachesTheWorker(t *testing.T) {
	t.Parallel()
	const sql = "select card_number from customers"
	python := startPython(t)
	python.query("SELECT analytics.orders", 10*ms, 5*ms, failed, func(span *tracepb.Span) {
		span.Name, span.TraceState, span.Status.Message = sql, sql, sql
		span.Attributes = append(span.Attributes, textAttribute("db.query.text", sql), textAttribute(nodetelemetry.AttrErrorType, sql))
		span.Events = []*tracepb.Span_Event{{Name: sql, Attributes: []*commonpb.KeyValue{textAttribute("exception.message", sql)}}}
	})
	python.query("card_number", 20*ms, 5*ms)
	python.query("", 30*ms, 5*ms, func(span *tracepb.Span) { span.Name, span.Attributes = sql, nil })

	last := python.end()

	assert.Equal(t, []string{
		"1 SELECT analytics.orders at 10ms for 5ms, failed, before the code start",
		"2 OTHER at 20ms for 5ms, before the code start",
	}, last.queries(t, python.started))
	assert.Equal(t, []string{"OTHER: 1 queries, 5ms", "SELECT: 1 queries, 5ms"}, last.totals(t))
	python.port.gotOnly(append(slices.Clone(namesOfTheSpanList), "analytics.orders", "SELECT analytics.orders"))
}

// The Python runtime writes a query down when it ends, and the threads of a
// script can send others meanwhile. While the node runs, a query has its place in
// the order they ended, so it keeps it and no other has the same one. The last
// send has all queries in the order they were sent.
func TestTheLastSendNumbersTheQueriesOfPythonInTheOrderTheyWereSent(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.codeStart(5 * ms)
	python.query("INSERT", 10*ms, 5*ms)
	python.query("UPDATE", 30*ms, 5*ms)
	python.query("MERGE", 30*ms, 7*ms)
	python.write()
	first := python.firstWith(3)
	python.query("DELETE", 20*ms, 1230*ms)
	python.query("SELECT", 1260*ms, 5*ms)
	python.write()
	second := python.firstWith(5)
	last := python.end()

	assert.Equal(t, []string{"1 INSERT at 10ms for 5ms", "2 UPDATE at 30ms for 5ms", "3 MERGE at 30ms for 7ms"}, first.queries(t, python.started))
	assert.Equal(t, []string{"4 DELETE at 20ms for 1.23s", "5 SELECT at 1.26s for 5ms"}, second.queries(t, python.started))
	assert.Equal(t, []string{
		"1 INSERT at 10ms for 5ms",
		"2 DELETE at 20ms for 1.23s",
		"3 UPDATE at 30ms for 5ms",
		"4 MERGE at 30ms for 7ms",
		"5 SELECT at 1.26s for 5ms",
	}, last.queries(t, python.started))
	ids := first.ids(t)
	maps.Copy(ids, second.ids(t))
	assert.Equal(t, ids, last.ids(t), "a query has the same id in every send")
}

// The place of a query counts the ones a send leaves out too, wherever they were
// sent. Of 601 queries the last send has the slowest 300: the one that was sent
// first and ended last, and the first 299 of the 300 that took 30 microseconds.
func TestThePlaceOfAQueryCountsTheOnesASendLeavesOut(t *testing.T) {
	t.Parallel()
	const µs = time.Microsecond
	python := startPython(t)
	python.query("DELETE", 1*ms, 100*ms)
	want := []int64{1}
	for pair := range time.Duration(300) {
		python.query("SELECT", 2*ms+pair*200*µs, 10*µs, rows(1))
		python.query("INSERT", 2*ms+pair*200*µs+100*µs, 30*µs, rows(2))
		if pair < 299 {
			want = append(want, 3+2*int64(pair))
		}
	}

	last := python.end()

	assert.Equal(t, want, last.positions(t))
	assert.Equal(t, []string{"DELETE: 1 queries, 100ms", "INSERT: 300 queries, 9ms, 600 rows", "SELECT: 300 queries, 3ms, 300 rows"}, last.totals(t))
	assert.Equal(t, 100*ms, last.split(t).warehouse.Round(10*µs))
}

// The worker refuses a request of more than 1 MiB, and with it all of the
// attempt's numbers. So a query names no table whose name is longer than 1 KiB,
// and a send with as many queries as it can have always fits.
func TestTheLastSendFitsThePortWhateverTheTablesAreCalled(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	longest := strings.Repeat("o", 1<<10)
	want := []string{"1 CREATE at 1ms for 1ms, before the code start"}
	python.query("CREATE "+longest+"o", 1*ms, 1*ms)
	for n := 2; n <= nodetelemetry.PortQueryLimit; n++ {
		python.query("CREATE "+longest, time.Duration(n)*ms, 1*ms)
		want = append(want, fmt.Sprintf("%d CREATE %s at %dms for 1ms, before the code start", n, longest, n))
	}

	last := python.end()

	assert.Equal(t, want, last.queries(t, python.started))
}
