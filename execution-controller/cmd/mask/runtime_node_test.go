package main

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

// runtimeNode is mask around the command of a node, which runs until the test
// ends it. The test plays the node's runtime: it writes the runtime's file into
// the telemetry folder.
type runtimeNode struct {
	*running
	port *telemetryPort
	// file is the path of the runtime's file.
	file string
	// started is when mask started. Every time in a test counts from it.
	started time.Time
	// until is the latest time in the file.
	until time.Duration
}

// startNode starts a node whose runtime writes the file name, and returns once
// the worker heard of it, which tells when mask started. The file is not there
// yet. change can alter the worker's port.
func startNode(t testing.TB, name string, change ...func(*telemetryPort)) *runtimeNode {
	t.Helper()
	p, port := newPod(t), newTelemetryPort(t, change...)
	p.writeToken(podToken("one"))
	p.writeCounters(cgroupForTest, time.Second, 2*mib, mib)
	folder := filepath.Join(p.dir, "telemetry")
	require.NoError(t, os.Mkdir(folder, 0o700))
	n := &runtimeNode{port: port, file: filepath.Join(folder, name)}
	n.running = p.start(untilFile("ended"), port.env(), recipe.TelemetryFolderEnv+"="+folder)
	n.started = timeOf(port.waitFor(1, nodetelemetry.PortTracesPath).runtimeSpan(t).GetStartTimeUnixNano())
	return n
}

// beside is the same node with a second runtime, which writes the file name into
// the same folder.
func (n *runtimeNode) beside(name string) *runtimeNode {
	return &runtimeNode{running: n.running, port: n.port, file: filepath.Join(filepath.Dir(n.file), name), started: n.started}
}

// append adds text to the end of the file. A new file is there with all of its
// text at once.
func (n *runtimeNode) append(text []byte) {
	n.pod.t.Helper()
	file, err := os.OpenFile(n.file, os.O_APPEND|os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		require.NoError(n.pod.t, os.WriteFile(n.file+".new", text, 0o600))
		require.NoError(n.pod.t, os.Rename(n.file+".new", n.file))
		return
	}
	require.NoError(n.pod.t, err)
	_, err = file.Write(text)
	require.NoError(n.pod.t, err)
	require.NoError(n.pod.t, file.Close())
}

// appendInTime adds text to the end of the file, once the latest time in it has
// come.
func (n *runtimeNode) appendInTime(text []byte) {
	n.pod.t.Helper()
	time.Sleep(time.Until(n.started.Add(n.until)))
	n.append(text)
}

// exit ends the node's command and returns the last send.
func (n *runtimeNode) exit() *sent {
	n.pod.t.Helper()
	n.pod.touch("ended")
	require.Equal(n.pod.t, 0, n.wait())
	require.Empty(n.pod.t, n.stderr.String())
	sends := n.port.lastSends()
	require.NotEmpty(n.pod.t, sends)
	return sends[len(sends)-1]
}

// told is what the send s tells of the node, a line for each fact. Times count
// from when mask started, and the runtime's work ends with the file.
func (n *runtimeNode) told(s *sent) []string {
	n.pod.t.Helper()
	return s.told(n.pod.t, n.started, n.started.Add(n.until))
}

// firstWith waits for the first send that has the query at position.
func (n *runtimeNode) firstWith(position int64) *sent {
	n.pod.t.Helper()
	return n.port.first(func(s *sent) bool { return slices.Contains(s.positions(n.pod.t), position) })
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

// waiting is the query a send says waits for its answer, and empty when it names
// none. The time it was sent counts from from.
func (s *sent) waiting(t testing.TB, from time.Time) string {
	t.Helper()
	var waiting []string
	for _, e := range s.runtimeSpan(t).GetEvents() {
		if e.GetName() == nodetelemetry.EventQueryWaiting {
			waiting = append(waiting, fmt.Sprintf("%d %s since %s", valueOf(e.GetAttributes(), nodetelemetry.AttrQueryPosition).GetIntValue(),
				valueOf(e.GetAttributes(), nodetelemetry.AttrDBOperationName).GetStringValue(), short(timeOf(e.GetTimeUnixNano()).Sub(from))))
		}
	}
	require.LessOrEqual(t, len(waiting), 1, "a send names one query at most")
	return strings.Join(waiting, "")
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
		name := valueOf(q.GetAttributes(), nodetelemetry.AttrDBOperationName).GetStringValue()
		if table := valueOf(q.GetAttributes(), nodetelemetry.AttrDBCollectionName); table != nil {
			name += " " + table.GetStringValue()
		}
		require.Equal(t, name, q.GetName())
		line := fmt.Sprintf("%d %s at %s for %s", positionOf(q), name, short(timeOf(q.GetStartTimeUnixNano()).Sub(from)), short(lengthOf(q)))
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

// ids are the ids of a send's query spans, by their names.
func (s *sent) ids(t testing.TB) map[string][]byte {
	t.Helper()
	_, queries := s.allSpans(t)
	ids := map[string][]byte{}
	for _, q := range queries {
		ids[q.GetName()] = q.GetSpanId()
	}
	return ids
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
