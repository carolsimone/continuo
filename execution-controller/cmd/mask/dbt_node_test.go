package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

const ms = time.Millisecond

// dbtNode is mask around the command of a dbt node, which runs until the test
// ends it. The test plays dbt: it writes dbt's log into the telemetry folder.
type dbtNode struct {
	*running
	port *telemetryPort
	// log is the path of dbt's log.
	log string
	// started is when mask started. Every time of an event counts from it.
	started time.Time
	// process is the id of the dbt that logs the events the test adds next.
	process int
	// events are the ones the log does not have yet, and until is the latest
	// time of all.
	events []dbtEvent
	until  time.Duration
}

// dbtEvent is one line of dbt's log.
type dbtEvent struct {
	process      int
	name, thread string
	at           time.Duration
	data         map[string]any
}

// startDbt starts a dbt node and returns once the worker heard of it, which
// tells when mask started. Its log is not there yet, and will start with the
// version of dbt. change can alter the worker's port.
func startDbt(t testing.TB, change ...func(*telemetryPort)) *dbtNode {
	t.Helper()
	p, port := newPod(t), newTelemetryPort(t, change...)
	p.writeToken(podToken("one"))
	p.writeCounters(cgroupForTest, time.Second, 2*mib, mib)
	folder := filepath.Join(p.dir, "telemetry")
	require.NoError(t, os.Mkdir(folder, 0o700))
	n := &dbtNode{port: port, log: filepath.Join(folder, "dbt.log"), process: 8}
	n.running = p.start(untilFile("ended"), port.env(), recipe.TelemetryFolderEnv+"="+folder)
	n.started = timeOf(port.waitFor(1, nodetelemetry.PortTracesPath).runtimeSpan(t).GetStartTimeUnixNano())
	n.version(0, "=1.12.8")
	return n
}

// version has dbt log at at that it starts, and which version it is.
func (n *dbtNode) version(at time.Duration, version string) {
	n.add(dbtEvent{name: "MainReportVersion", thread: "MainThread", at: at, data: map[string]any{"version": version}})
}

// event has dbt log the event name on thread at at.
func (n *dbtNode) event(name, thread string, at time.Duration) {
	n.add(dbtEvent{name: name, thread: thread, at: at})
}

// send has dbt log that thread sent a query at at, after the event with the
// connection it uses for that.
func (n *dbtNode) send(thread string, at time.Duration, sql string) {
	n.event("ConnectionUsed", thread, at)
	n.sql(thread, at, sql)
}

// sql has dbt log at at the SQL of the query thread sent.
func (n *dbtNode) sql(thread string, at time.Duration, sql string) {
	n.add(dbtEvent{name: "SQLQuery", thread: thread, at: at, data: map[string]any{"sql": sql}})
}

// answer has dbt log at at that thread's query took elapsed seconds and got
// the answer status.
func (n *dbtNode) answer(thread string, at time.Duration, elapsed float64, status string) {
	n.add(dbtEvent{name: "SQLQueryStatus", thread: thread, at: at, data: map[string]any{"elapsed": elapsed, "status": status}})
}

// query has dbt log a query thread sent at at, which took that long. The event
// with the answer comes a little later, as dbt's does.
func (n *dbtNode) query(thread string, at, took time.Duration, sql, status string) {
	n.send(thread, at, sql)
	n.answer(thread, at+took+took/10, took.Seconds(), status)
}

func (n *dbtNode) add(e dbtEvent) {
	e.process = n.process
	n.events = append(n.events, e)
	n.until = max(n.until, e.at)
}

// write writes the events into the log, once the time of the last one has come.
func (n *dbtNode) write() {
	n.pod.t.Helper()
	time.Sleep(time.Until(n.started.Add(n.until)))
	n.append(n.lines())
}

// lines are the lines of the log for the events, in the order of their times.
func (n *dbtNode) lines() []byte {
	n.pod.t.Helper()
	slices.SortStableFunc(n.events, func(a, b dbtEvent) int { return cmp.Compare(a.at, b.at) })
	var text []byte
	for _, e := range n.events {
		line, err := json.Marshal(map[string]any{
			"info": map[string]any{
				"name": e.name, "pid": e.process, "thread": e.thread, "level": "debug", "msg": fmt.Sprint(e.data),
				"ts": n.started.Add(e.at).UTC().Format(dbtTime),
			},
			"data": e.data,
		})
		require.NoError(n.pod.t, err)
		text = append(append(text, line...), '\n')
	}
	n.events = nil
	return text
}

// dbtTime is how dbt writes the time of an event.
const dbtTime = "2006-01-02T15:04:05.000000Z"

// append adds text to the end of the log. A new log is there with all of its
// text at once.
func (n *dbtNode) append(text []byte) {
	n.pod.t.Helper()
	log, err := os.OpenFile(n.log, os.O_APPEND|os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		require.NoError(n.pod.t, os.WriteFile(n.log+".new", text, 0o600))
		require.NoError(n.pod.t, os.Rename(n.log+".new", n.log))
		return
	}
	require.NoError(n.pod.t, err)
	_, err = log.Write(text)
	require.NoError(n.pod.t, err)
	require.NoError(n.pod.t, log.Close())
}

// rename makes room for a new log as dbt does when its log is full: the full
// one becomes dbt.log.1, the one before it dbt.log.2, and so on up to 5.
func (n *dbtNode) rename() {
	n.pod.t.Helper()
	for number := 4; number > 0; number-- {
		if err := os.Rename(fmt.Sprintf("%s.%d", n.log, number), fmt.Sprintf("%s.%d", n.log, number+1)); err != nil {
			require.ErrorIs(n.pod.t, err, os.ErrNotExist)
		}
	}
	require.NoError(n.pod.t, os.Rename(n.log, n.log+".1"))
}

// end writes what is left, ends the node's command, and returns the last send.
func (n *dbtNode) end() *sent {
	n.pod.t.Helper()
	n.write()
	n.pod.touch("ended")
	require.Equal(n.pod.t, 0, n.wait())
	require.Empty(n.pod.t, n.stderr.String())
	sends := n.port.lastSends()
	require.NotEmpty(n.pod.t, sends)
	return sends[len(sends)-1]
}

// told is what the send s tells of the node, a line for each fact. Times count
// from when mask started, and the runtime's work ends with the log.
func (n *dbtNode) told(s *sent) []string {
	n.pod.t.Helper()
	return s.told(n.pod.t, n.started, n.started.Add(n.until))
}

// told is what a send tells of the files of the node's runtime, a line for each
// fact: when the node's code started, how the time between from and until
// splits up, the totals and the queries. Every time counts from from, and
// between until and the runtime's end the runtime only works.
func (s *sent) told(t testing.TB, from, until time.Time) []string {
	t.Helper()
	runtime := s.runtimeSpan(t)
	var told []string
	if name := s.attribute(t, nodetelemetry.AttrNodeRuntime); name != nil {
		told = append(told, name.GetStringValue())
	}
	for _, e := range runtime.GetEvents() {
		if e.GetName() == nodetelemetry.EventNodeCodeStart {
			told = append(told, "code start at "+short(timeOf(e.GetTimeUnixNano()).Sub(from)))
		}
	}
	split := s.split(t)
	if split.work != nil {
		*split.work -= timeOf(runtime.GetEndTimeUnixNano()).Sub(until)
	} else if split.start != nil {
		*split.start -= timeOf(runtime.GetEndTimeUnixNano()).Sub(until)
	}
	if split.start != nil {
		*split.start -= from.Sub(timeOf(runtime.GetStartTimeUnixNano()))
	}
	for _, part := range []struct {
		name string
		time *time.Duration
	}{{"runtime start", split.start}, {"warehouse time", split.warehouse}, {"runtime work", split.work}} {
		if part.time != nil {
			told = append(told, part.name+" "+short(*part.time))
		}
	}
	return slices.Concat(told, s.totals(t), s.queries(t, from))
}

// split is how the runtime span of a send says its time splits up. A part it
// does not name is nil.
type split struct{ start, warehouse, work *time.Duration }

// split reads the split of a send. Its parts add up to the length of the span.
func (s *sent) split(t testing.TB) split {
	t.Helper()
	read := func(name string) *time.Duration {
		value := s.attribute(t, name)
		if value == nil {
			return nil
		}
		part := inSeconds(value)
		return &part
	}
	parts := split{read(nodetelemetry.AttrRuntimeStartTime), read(nodetelemetry.AttrWarehouseTime), read(nodetelemetry.AttrRuntimeWorkTime)}
	if parts.warehouse != nil {
		require.NotNil(t, parts.start, "the two come together")
		sum := *parts.start + *parts.warehouse
		if parts.work != nil {
			sum += *parts.work
		}
		assert.InDelta(t, s.length(t), sum, float64(time.Microsecond), "the parts add up to the whole")
	}
	return parts
}

// totals are the totals of a send, a line for each kind of query.
func (s *sent) totals(t testing.TB) []string {
	t.Helper()
	var totals []string
	runtime := s.runtimeSpan(t)
	for _, e := range runtime.GetEvents() {
		if e.GetName() != nodetelemetry.EventQueryTotals {
			continue
		}
		// The last send comes a little after the runtime span's end.
		if at := e.GetTimeUnixNano(); s.isLast(t) {
			require.Greater(t, at, runtime.GetEndTimeUnixNano(), "the time of the send")
			require.False(t, timeOf(at).After(s.at), "the time of the send")
		} else {
			require.Equal(t, runtime.GetEndTimeUnixNano(), at, "the time of the send")
		}
		line := fmt.Sprintf("%s: %d queries, %s", valueOf(e.GetAttributes(), nodetelemetry.AttrDBOperationName).GetStringValue(),
			valueOf(e.GetAttributes(), nodetelemetry.AttrQueryCount).GetIntValue(), short(inSeconds(valueOf(e.GetAttributes(), nodetelemetry.AttrQueryTime))))
		if rows := valueOf(e.GetAttributes(), nodetelemetry.AttrQueryRows); rows != nil {
			line += fmt.Sprintf(", %d rows", rows.GetIntValue())
		}
		totals = append(totals, line)
	}
	return totals
}

// queries are the query spans of a send, a line for each. The time a query was
// sent counts from from.
func (s *sent) queries(t testing.TB, from time.Time) []string {
	t.Helper()
	runtime, spans := s.allSpans(t)
	var queries []string
	for _, q := range spans {
		require.Equal(t, runtime.GetTraceId(), q.GetTraceId())
		require.Equal(t, runtime.GetSpanId(), q.GetParentSpanId())
		require.Len(t, q.GetSpanId(), 8)
		require.Equal(t, tracepb.Span_SPAN_KIND_CLIENT, q.GetKind())
		kind := valueOf(q.GetAttributes(), nodetelemetry.AttrDBOperationName).GetStringValue()
		require.Equal(t, kind, q.GetName())
		line := fmt.Sprintf("%d %s at %s for %s", positionOf(q), kind, short(timeOf(q.GetStartTimeUnixNano()).Sub(from)), short(lengthOf(q)))
		if rows := valueOf(q.GetAttributes(), nodetelemetry.AttrDBResponseReturnedRows); rows != nil {
			line += fmt.Sprintf(", %d rows", rows.GetIntValue())
		}
		if kind := valueOf(q.GetAttributes(), nodetelemetry.AttrErrorType); kind != nil {
			require.Equal(t, nodetelemetry.ErrorTypeOther, kind.GetStringValue())
			require.Equal(t, tracepb.Status_STATUS_CODE_ERROR, q.GetStatus().GetCode())
			require.Empty(t, q.GetStatus().GetMessage())
			line += ", failed"
		} else {
			require.Nil(t, q.GetStatus())
		}
		before := valueOf(q.GetAttributes(), nodetelemetry.AttrQueryBeforeCodeStart)
		require.NotNil(t, before)
		if before.GetBoolValue() {
			line += ", before the code start"
		}
		queries = append(queries, line)
	}
	return queries
}

// positions are the places of a send's queries among all of the attempt's.
func (s *sent) positions(t testing.TB) []int64 {
	t.Helper()
	_, queries := s.allSpans(t)
	var positions []int64
	for _, q := range queries {
		positions = append(positions, positionOf(q))
	}
	return positions
}

// firstWith waits for the first send that has the query at position.
func (n *dbtNode) firstWith(position int64) *sent {
	n.pod.t.Helper()
	return n.port.first(func(s *sent) bool { return slices.Contains(s.positions(n.pod.t), position) })
}

// positionOf is the place of the query span q among the attempt's queries.
func positionOf(q *tracepb.Span) int64 {
	return valueOf(q.GetAttributes(), nodetelemetry.AttrQueryPosition).GetIntValue()
}

// lengthOf is how long the span q lasts.
func lengthOf(q *tracepb.Span) time.Duration {
	return timeOf(q.GetEndTimeUnixNano()).Sub(timeOf(q.GetStartTimeUnixNano()))
}

// timeOf is the time a span gives as nanoseconds since 1970-01-01 UTC.
func timeOf(nanos uint64) time.Time { return time.Unix(0, int64(nanos)) } //nolint:gosec // G115: the time of a test

// inSeconds is the length of time an attribute gives in seconds.
func inSeconds(value *commonpb.AnyValue) time.Duration {
	return time.Duration(math.Round(value.GetDoubleValue() * float64(time.Second)))
}

// short writes d without the digits below 10 microseconds. dbt's own times end
// at a microsecond.
func short(d time.Duration) string { return d.Round(10 * time.Microsecond).String() }
