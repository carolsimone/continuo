package main

import (
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// The last send tells when the node's code started, how the time splits up and
// what each query did. The Python runtime can send a query before it runs the
// node's script. The script reads from two threads here, which wait from 60 ms to
// 110 ms: 50 ms of warehouse time for 80 ms of queries. The runtime writes each
// query down when it sends it and once it has ended, which makes one query. A
// runtime of version 0.22.0 writes only the second line, and that is enough.
func TestTheLastSendTellsWhatPythonDidWithTheTime(t *testing.T) {
	t.Parallel()
	for name, onlyEnded := range map[string]bool{"sent and ended": false, "only ended": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			python := startPython(t)
			python.onlyEnded = onlyEnded
			python.query("SELECT", 10*ms, 20*ms, rows(1))
			python.codeStart(40 * ms)
			python.query("SELECT", 60*ms, 40*ms, rows(3))
			python.query("SELECT", 70*ms, 40*ms, rows(5))
			python.query("SELECT", 115*ms, 5*ms, failed)
			python.query("CREATE analytics.orders", 120*ms, 5*ms, worked)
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
		})
	}
}

// Kubernetes stops a pod with SIGTERM, and that ends the Python runtime at once:
// it writes nothing more. The query it waited for then ended there, as failed, and
// its time is warehouse time.
func TestAPythonNodeStoppedWhileAQueryWaitsHasThatQueryAsFailed(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.codeStart(5 * ms)
	python.query("SELECT", 10*ms, 5*ms, rows(3))
	python.send("INSERT analytics.orders", 40*ms)
	python.write()

	require.NoError(t, python.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, 128+int(syscall.SIGTERM), python.wait())

	last := python.port.lastSends()[0]
	runtime, queries := last.allSpans(t)
	require.Len(t, queries, 2)
	assert.Equal(t, runtime.GetEndTimeUnixNano(), queries[1].GetEndTimeUnixNano())
	waited := lengthOf(queries[1])
	assert.Equal(t, []string{
		"python",
		"code start at 5ms",
		"runtime start 5ms",
		"warehouse time " + short(5*ms+waited),
		"runtime work 30ms",
		"INSERT: 1 queries, " + short(waited),
		"SELECT: 1 queries, 5ms, 3 rows",
		"1 SELECT at 10ms for 5ms, 3 rows",
		"2 INSERT analytics.orders at 40ms for " + short(waited) + ", failed",
	}, last.told(t, python.started, timeOf(runtime.GetEndTimeUnixNano())))
	assert.Empty(t, last.waiting(t, python.started), "no query waits once the runtime has exited")
	python.port.gotOnly(append(slices.Clone(namesOfTheSpanList), "analytics.orders", "INSERT analytics.orders"))
}

// The first query can be the one that connects to the warehouse, before the node's
// code starts. The line that tells of it is then the only one in the file, and
// enough to say how the time splits up.
func TestAPythonNodeStoppedInItsFirstQueryHasThatQueryAsFailed(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.send("SELECT", 10*ms)
	python.write()
	python.port.first(func(s *sent) bool { return s.waiting(t, python.started) == "1 SELECT since 10ms" })

	require.NoError(t, python.cmd.Process.Signal(syscall.SIGTERM))
	require.Equal(t, 128+int(syscall.SIGTERM), python.wait())

	last := python.port.lastSends()[0]
	runtime, queries := last.allSpans(t)
	require.Len(t, queries, 1)
	waited := lengthOf(queries[0])
	assert.Equal(t, []string{
		"python",
		"runtime start 10ms",
		"warehouse time " + short(waited),
		"SELECT: 1 queries, " + short(waited),
		"1 SELECT at 10ms for " + short(waited) + ", failed, before the code start",
	}, last.told(t, python.started, timeOf(runtime.GetEndTimeUnixNano())))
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

// A script can compute for long before it sends a query, or send none. The file
// then holds only the code start, and all of the time after it is runtime work.
func TestAPythonNodeThatOnlyComputesHasItsWork(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.codeStart(10 * ms)
	python.until = 30 * ms

	last := python.end()

	assert.Equal(t, []string{"python", "code start at 10ms", "runtime start 10ms", "warehouse time 0s", "runtime work 20ms"}, python.told(last))
}

// The runtime writes one span on each line. OpenTelemetry's JSON allows several on
// one line too, and then each of them counts.
func TestEverySpanOfALineCounts(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.append(spanLine(t, querySpan("CREATE", python.nanos(1*ms), python.nanos(3*ms)), querySpan("INSERT", python.nanos(4*ms), python.nanos(5*ms))))

	last := python.exit()

	assert.Equal(t, []string{
		"1 CREATE at 1ms for 2ms, before the code start",
		"2 INSERT at 4ms for 1ms, before the code start",
	}, last.queries(t, python.started))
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
	python.add(querySpan(sql, python.nanos(30*ms), python.nanos(35*ms), func(span *tracepb.Span) { span.Attributes = nil }))
	waits := sentSpan(querySpan("card_number", python.nanos(40*ms), python.nanos(40*ms)))
	waits.Attributes = append(waits.Attributes, textAttribute("db.query.text", sql))
	python.add(waits)
	python.write()
	python.port.first(func(s *sent) bool { return s.waiting(t, python.started) == "3 OTHER since 40ms" })

	last := python.end()

	queries := last.queries(t, python.started)
	require.Len(t, queries, 3)
	assert.Equal(t, []string{
		"1 SELECT analytics.orders at 10ms for 5ms, failed, before the code start",
		"2 OTHER at 20ms for 5ms, before the code start",
	}, queries[:2])
	assert.Regexp(t, `^3 OTHER at 40ms for \S+, failed, before the code start$`, queries[2])
	python.port.gotOnly(append(slices.Clone(namesOfTheSpanList), "analytics.orders", "SELECT analytics.orders"))
}

// The Python runtime writes a query down when it sends it, and the threads of a
// script can send others meanwhile. So a query has its place in that order from
// the start, a send names the one that waits, and its time is warehouse time
// already.
func TestAQueryOfPythonHasItsPlaceAndItsTimeWhileItWaits(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.codeStart(5 * ms)
	python.query("INSERT", 10*ms, 5*ms)
	end := python.send("DELETE analytics.orders", 20*ms)
	python.query("UPDATE", 30*ms, 5*ms)
	python.write()
	waiting := python.firstWith(3)
	end(1200*ms, rows(4))
	python.write()
	ended := python.firstWith(2)
	last := python.end()

	assert.Equal(t, "2 DELETE since 20ms", waiting.waiting(t, python.started))
	assert.Equal(t, []string{"1 INSERT at 10ms for 5ms", "3 UPDATE at 30ms for 5ms"}, waiting.queries(t, python.started))
	assert.Equal(t, []string{"INSERT: 1 queries, 5ms", "UPDATE: 1 queries, 5ms"}, waiting.totals(t))
	split := waiting.split(t)
	assert.Equal(t, "5ms", short(*split.start))
	assert.Equal(t, "10ms", short(*split.work))
	assert.InDelta(t, waiting.length(t)-15*ms, *split.warehouse, float64(time.Microsecond))

	assert.Empty(t, ended.waiting(t, python.started))
	assert.Equal(t, []string{"2 DELETE analytics.orders at 20ms for 1.2s, 4 rows"}, ended.queries(t, python.started))
	assert.Equal(t, []string{
		"1 INSERT at 10ms for 5ms",
		"2 DELETE analytics.orders at 20ms for 1.2s, 4 rows",
		"3 UPDATE at 30ms for 5ms",
	}, last.queries(t, python.started))
	ids := waiting.ids(t)
	maps.Copy(ids, ended.ids(t))
	assert.Equal(t, ids, last.ids(t), "a query has the same id in every send")
}

// Two threads of a script can send a query at nearly the same moment, and the one
// that sent the later one can be first to write it down. Each query keeps the
// place it got then, so no reader sees one change its number as the node ends. That
// holds too when the runtime could not write down that it sent one of them: that one
// has the place in which its end came.
func TestAQueryOfPythonKeepsItsPlaceWhicheverThreadWasFirstToWrite(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.codeStart(5 * ms)
	endUpdate := python.send("UPDATE", 20*ms)
	python.write()
	endInsert := python.send("INSERT", 19*ms)
	endUpdate(5 * ms)
	endInsert(8 * ms)
	python.add(querySpan("DELETE", python.nanos(18*ms), python.nanos(28*ms)))
	python.write()
	first := python.firstWith(3)
	last := python.end()

	assert.Equal(t, []string{"1 UPDATE at 20ms for 5ms", "2 INSERT at 19ms for 8ms", "3 DELETE at 18ms for 10ms"}, first.queries(t, python.started))
	assert.Equal(t, first.queries(t, python.started), last.queries(t, python.started))
	assert.Equal(t, first.ids(t), last.ids(t))
}

// A process the script started can go on after the Python runtime has exited, and
// write the end of its query down then. The query ended with the runtime, as
// failed, and counts once, also when the worker takes the last send only later.
func TestAQueryWhoseEndComesAfterTheRuntimeExitedCountsOnce(t *testing.T) {
	t.Parallel()
	written := make(chan struct{})
	python := startPython(t, func(port *telemetryPort) {
		port.status = func(r *sent) int {
			if last := port.lastSends(); len(last) == 0 || r != last[0] {
				return http.StatusOK
			}
			select {
			case <-written:
			case <-time.After(10 * time.Second):
			}
			return http.StatusServiceUnavailable
		}
	})
	python.codeStart(5 * ms)
	end := python.send("SELECT", 10*ms)
	python.write()
	python.pod.touch("ended")
	require.Eventually(t, func() bool { return len(python.port.lastSends()) > 0 }, 10*time.Second, 5*time.Millisecond)
	end(20*ms, rows(3))
	python.write()
	close(written)
	require.Equal(t, 0, python.wait())

	sends := python.port.lastSends()
	require.Greater(t, len(sends), 1, "the last send is made again")
	queries := sends[len(sends)-1].queries(t, python.started)
	require.Len(t, queries, 1)
	assert.Regexp(t, `^1 SELECT at 10ms for \S+, failed$`, queries[0])
	assert.Equal(t, sends[0].queries(t, python.started), queries)
}

// A Python runtime of version 0.22.0 writes a query down only once it has ended,
// and the threads of a script can send others meanwhile. While the node runs, a
// query has its place in the order they ended, so it keeps it and no other has the
// same one. The last send has all queries in the order they were sent.
func TestTheLastSendNumbersTheQueriesOfAnOlderPythonInTheOrderTheyWereSent(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.onlyEnded = true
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
	warehouse := last.split(t).warehouse
	require.NotNil(t, warehouse)
	assert.Equal(t, 100*ms, warehouse.Round(10*µs))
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
