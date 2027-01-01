package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// dbtNode is a node whose runtime is dbt. The test writes dbt's log.
type dbtNode struct {
	*runtimeNode
	// pid is the process id of the dbt that logs the events the test adds next.
	pid int
	// events are the ones the log does not have yet.
	events []dbtEvent
}

// dbtEvent is one line of dbt's log.
type dbtEvent struct {
	pid          int
	name, thread string
	at           time.Duration
	data         map[string]any
}

// startDbt starts a dbt node. Its log is not there yet, and will start with the
// version of dbt. change can alter the worker's port.
func startDbt(t testing.TB, change ...func(*telemetryPort)) *dbtNode {
	t.Helper()
	n := &dbtNode{runtimeNode: startNode(t, "dbt.log", change...), pid: 8}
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
	e.pid = n.pid
	n.events = append(n.events, e)
	n.until = max(n.until, e.at)
}

// write writes the events into the log, once the time of the last one has come.
func (n *dbtNode) write() {
	n.pod.t.Helper()
	n.appendInTime(n.lines())
}

// lines are the lines of the log for the events, in the order of their times.
func (n *dbtNode) lines() []byte {
	n.pod.t.Helper()
	slices.SortStableFunc(n.events, func(a, b dbtEvent) int { return cmp.Compare(a.at, b.at) })
	var text []byte
	for _, e := range n.events {
		line, err := json.Marshal(map[string]any{
			"info": map[string]any{
				"name": e.name, "pid": e.pid, "thread": e.thread, "level": "debug", "msg": fmt.Sprint(e.data),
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

// dbtTime is how dbt writes the time of an event, but for one whose last three digits
// are zeros: it leaves them out.
const dbtTime = "2006-01-02T15:04:05.000000Z"

// rename makes room for a new log as dbt does when its log is full: the full
// one becomes dbt.log.1, the one before it dbt.log.2, and so on up to 5.
func (n *dbtNode) rename() {
	n.pod.t.Helper()
	for number := 4; number > 0; number-- {
		if err := os.Rename(fmt.Sprintf("%s.%d", n.file, number), fmt.Sprintf("%s.%d", n.file, number+1)); err != nil {
			require.ErrorIs(n.pod.t, err, os.ErrNotExist)
		}
	}
	require.NoError(n.pod.t, os.Rename(n.file, n.file+".1"))
}

// end writes what is left, ends the node's command, and returns the last send.
func (n *dbtNode) end() *sent {
	n.pod.t.Helper()
	n.write()
	return n.exit()
}
