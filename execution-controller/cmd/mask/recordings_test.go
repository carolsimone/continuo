package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

var updateRecordings = flag.Bool("update", false, "record the files under testdata again whose versions of the runtime have moved, which needs Docker, and rewrite what the last send tells of every file")

// recording is a folder under testdata with what a real runtime wrote into the
// telemetry folder: its file, the versions of the packages that wrote it
// (versions.txt), and what the last send tells of it (last-send.txt).
// testdata/record.sh writes the first two, with the versions that pinned finds in
// the file pins, a path from the repository's root.
type recording struct {
	folder, pins string
	pinned       *regexp.Regexp
}

// file is the path of the file name of the recording.
func (r recording) file(name string) string { return filepath.Join("testdata", r.folder, name) }

// moved are the pinned versions the file was not recorded with, each as
// PACKAGE==VERSION.
func (r recording) moved(t *testing.T) []string {
	t.Helper()
	pins, err := os.ReadFile(filepath.Join("..", "..", "..", r.pins))
	require.NoError(t, err)
	recorded, err := os.ReadFile(r.file("versions.txt"))
	if err != nil {
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	pinned := r.pinned.FindAllStringSubmatch(string(pins), -1)
	require.NotEmpty(t, pinned, "%s pins no version of the runtime", r.pins)
	var moved []string
	for _, p := range pinned {
		if version := p[1] + "==" + p[2]; !slices.Contains(lines(string(recorded)), version) {
			moved = append(moved, version)
		}
	}
	return moved
}

// record requires the recording to be of the pinned versions. With -update it
// first records one again that is not.
func (r recording) record(t *testing.T) {
	t.Helper()
	if *updateRecordings && len(r.moved(t)) != 0 {
		record := exec.Command("sh", filepath.Join("testdata", "record.sh"), r.folder) //nolint:gosec // G204: the package's own script
		out, err := record.CombinedOutput()
		require.NoError(t, err, "%s", out)
	}
	require.Empty(t, r.moved(t), "%s pins other versions than %s was recorded with: run this test with -update", r.pins, r.file(""))
}

// check requires told to be what the last send tells of the recording, and
// returns it as one text. With -update it rewrites that.
func (r recording) check(t *testing.T, told []string) string {
	t.Helper()
	text := strings.Join(told, "\n") + "\n"
	if *updateRecordings {
		require.NoError(t, os.WriteFile(r.file("last-send.txt"), []byte(text), 0o600))
	}
	want, err := os.ReadFile(r.file("last-send.txt"))
	require.NoError(t, err)
	assert.Equal(t, string(want), text)
	return text
}

// lockedPackage is a package of dbt in a uv.lock.
var lockedPackage = regexp.MustCompile(`name = "(dbt-[^"]+)"\nversion = "([^"]+)"`)

// Each recorded log is of a real dbt that built dbt-logs/project in two commands: first
// a table whose template sends a query, and then a seed of 3 rows, two tables of it, a
// test, and a table that fails. So all the second command does comes after the code
// start. dbt writes the log here once more, each line at its time.
func TestTheLastSendTellsWhatARecordedLogOfDbtHolds(t *testing.T) {
	t.Parallel()
	for _, recorded := range []recording{
		{"dbt-logs/postgres", "dbt/base/Dockerfile", regexp.MustCompile(`"(dbt-[^"=]+)==([^"]+)"`)},
		{"dbt-logs/trino", "tests/trino-seed-load/uv.lock", lockedPackage},
		{"dbt-logs/duckdb", "tests/duckdb-seed-load/uv.lock", lockedPackage},
		{"dbt-logs/postgres-oldest", "deploy/dbt-image-contract.md", regexp.MustCompile(`(dbt-core) ([0-9.]+) or later`)},
	} {
		t.Run(recorded.folder, func(t *testing.T) {
			t.Parallel()
			recorded.record(t)

			dbt := startDbt(t)
			from, events := dbt.replay(recorded.file("dbt.log"))
			last := dbt.end()

			told := recorded.check(t, last.told(t, from, dbt.started.Add(dbt.until)))
			// This holds for every engine and version, so -update cannot hide it.
			queries, sent := last.queries(t, from), eventsOf(events, "SQLQuery")
			assert.Contains(t, told, "\ncode start at ")
			require.Len(t, queries, len(sent))
			assert.NotEmpty(t, having(queries, "before the code start"))
			assert.Len(t, having(queries, ", 3 rows"), 3, "the seed and the two tables")
			require.Len(t, having(queries, ", failed"), 1)
			assert.Regexp(t, `^\d+ CREATE at \S+ for \S+, failed$`, having(queries, ", failed")[0])
			ofTemplate := slices.IndexFunc(sent, func(e dbtEvent) bool { return strings.Contains(fmt.Sprint(e.data["sql"]), "of_the_template") })
			require.NotEqual(t, -1, ofTemplate)
			executing := eventsOf(events, "NodeExecuting")
			require.NotEmpty(t, executing)
			assert.Less(t, sent[ofTemplate].at, executing[0].at, "dbt sends the query of a template before it executes the node")
			assert.NotContains(t, queries[ofTemplate], "before the code start", "the query of a template is the model's")
			dbt.port.gotOnly(namesOfTheSpanList)
		})
	}
}

// Each recorded file is of a real run of python-spans/node: a read that fails, a
// read of 3 rows, and the write of them. The Python runtime writes it here once
// more, each line at its time.
func TestTheLastSendTellsWhatRecordedSpansOfPythonHold(t *testing.T) {
	t.Parallel()
	for _, engine := range []string{"postgres", "trino", "duckdb"} {
		t.Run(engine, func(t *testing.T) {
			t.Parallel()
			// The e2e suite's Python nodes run on Postgres, and the runtime has one
			// version for all three engines.
			recorded := recording{"python-spans/" + engine, "tests/e2e/fixtures/py-probe/Dockerfile", regexp.MustCompile(`(continuo-python-runtime)-postgres:v([0-9.]+)`)}
			recorded.record(t)

			python := startPython(t)
			from, spans := python.replay(recorded.file(spansFile))
			last := python.end()

			told := recorded.check(t, last.told(t, from, python.started.Add(python.until)))
			// This holds for every engine and version, so -update cannot hide it.
			queries := last.queries(t, from)
			assert.Contains(t, told, "\ncode start at ")
			ended := slices.DeleteFunc(slices.Clone(spans), func(span *tracepb.Span) bool { return span.GetKind() != tracepb.Span_SPAN_KIND_CLIENT })
			assert.Len(t, spans, 1+2*len(ended), "the code start, and each query as it was sent and as it ended")
			assert.Len(t, queries, len(ended))
			assert.Len(t, having(queries, ", 3 rows"), 2, "the read and the write")
			assert.Len(t, having(queries, " INSERT analytics.orders at "), 1)
			require.Len(t, having(queries, ", failed"), 1)
			assert.Regexp(t, `^\d+ SELECT at \S+ for \S+, failed$`, having(queries, ", failed")[0])
			names := slices.Clone(namesOfTheSpanList)
			for _, span := range ended {
				if table := valueOf(span.GetAttributes(), nodetelemetry.AttrDBCollectionName); table != nil {
					names = append(names, table.GetStringValue(), span.GetName())
				}
			}
			python.port.gotOnly(names)
		})
	}
}

// having are the lines that have part in them.
func having(lines []string, part string) []string {
	return slices.DeleteFunc(slices.Clone(lines), func(line string) bool { return !strings.Contains(line, part) })
}

// eventsOf are the events with the name.
func eventsOf(events []dbtEvent, name string) []dbtEvent {
	return slices.DeleteFunc(slices.Clone(events), func(e dbtEvent) bool { return e.name != name })
}

// replay has dbt write the log at path once more, as if it started now: each
// line at its time, and with the new time in it. It returns the time of the
// first line, and the events of the log.
func (n *dbtNode) replay(path string) (time.Time, []dbtEvent) {
	n.pod.t.Helper()
	recorded, err := os.ReadFile(path) //nolint:gosec // G304: a log of this package's testdata
	require.NoError(n.pod.t, err)
	n.events = nil // The recorded log has the version of its own dbt.
	from, first := time.Now().UTC().Truncate(time.Microsecond), time.Time{}
	var events []dbtEvent
	for line := range strings.Lines(string(recorded)) {
		var event struct {
			Info struct {
				Name string `json:"name"`
				At   string `json:"ts"`
			} `json:"info"`
			Data map[string]any `json:"data"`
		}
		require.NoError(n.pod.t, json.Unmarshal([]byte(line), &event))
		// dbt leaves the last three digits of a time out when they are zeros.
		written, err := time.Parse(time.RFC3339Nano, event.Info.At)
		require.NoError(n.pod.t, err)
		if first.IsZero() {
			first = written
		}
		at := from.Add(written.Sub(first))
		n.until = max(n.until, at.Sub(n.started))
		n.appendInTime([]byte(strings.ReplaceAll(line, event.Info.At, at.Format(dbtTime))))
		events = append(events, dbtEvent{name: event.Info.Name, at: at.Sub(n.started), data: event.Data})
	}
	return from, events
}

// replay has the Python runtime write the spans at path once more, as if it
// started now: each line at the time its span ends, and with the new times in
// it. It returns when the first span starts, and the recorded spans.
func (n *pythonNode) replay(path string) (time.Time, []*tracepb.Span) {
	n.pod.t.Helper()
	recorded, err := os.ReadFile(path) //nolint:gosec // G304: a file of this package's testdata
	require.NoError(n.pod.t, err)
	from := time.Now()
	var spans []*tracepb.Span
	for line := range strings.Lines(string(recorded)) {
		var data tracepb.TracesData
		require.NoError(n.pod.t, protojson.Unmarshal([]byte(line), &data))
		span := data.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
		spans = append(spans, span)
		now := func(nanos uint64) time.Time {
			return from.Add(timeOf(nanos).Sub(timeOf(spans[0].GetStartTimeUnixNano())))
		}
		for _, nanos := range []uint64{span.GetStartTimeUnixNano(), span.GetEndTimeUnixNano()} {
			line = strings.ReplaceAll(line, fmt.Sprintf("%q", fmt.Sprint(nanos)), fmt.Sprintf("%q", fmt.Sprint(now(nanos).UnixNano())))
		}
		n.until = max(n.until, now(span.GetEndTimeUnixNano()).Sub(n.started))
		n.appendInTime([]byte(line))
	}
	return from, spans
}

// namesOfTheSpanList are the texts of the span list a request can hold, with the
// units of the numbers. Beside them a request can hold the table of a query.
var namesOfTheSpanList = slices.Concat(nodetelemetry.DBOperationNameValues, nodetelemetry.NodeRuntimeValues, []string{
	nodetelemetry.MetricContainerMemoryWorkingSet, nodetelemetry.MetricMemoryPeak, "By", nodetelemetry.MetricContainerCPUTime, "s",
	nodetelemetry.SpanRuntime, nodetelemetry.EventNodeCodeStart, nodetelemetry.EventQueryTotals, nodetelemetry.EventQueryWaiting,
	nodetelemetry.AttrLastSend, nodetelemetry.AttrWholeQueryList, nodetelemetry.AttrMachineClockOffset, nodetelemetry.AttrNodeRuntime,
	nodetelemetry.AttrRuntimeStartTime, nodetelemetry.AttrWarehouseTime, nodetelemetry.AttrRuntimeWorkTime,
	nodetelemetry.AttrQueryCount, nodetelemetry.AttrQueryTime, nodetelemetry.AttrQueryRows,
	nodetelemetry.AttrDBOperationName, nodetelemetry.AttrQueryPosition, nodetelemetry.AttrQueryBeforeCodeStart,
	nodetelemetry.AttrDBResponseReturnedRows, nodetelemetry.AttrErrorType, nodetelemetry.ErrorTypeOther,
	nodetelemetry.AttrDBCollectionName,
})

// gotOnly requires every text in every request the port got to be one of texts,
// so that none is SQL.
func (port *telemetryPort) gotOnly(texts []string) {
	port.t.Helper()
	require.NotEmpty(port.t, port.to(nodetelemetry.PortMetricsPath))
	for _, s := range port.all() {
		assert.Subset(port.t, texts, slices.Concat(textsIn(port.t, s.metrics), textsIn(port.t, s.spans)), "a request holds a text that is none of the span list's, such as SQL")
	}
}

// textsIn are the texts in every field of message.
func textsIn(t testing.TB, message proto.Message) []string {
	t.Helper()
	var texts []string
	require.NoError(t, protorange.Range(message.ProtoReflect(), func(at protopath.Values) error {
		if text, ok := at.Index(-1).Value.Interface().(string); ok {
			texts = append(texts, text)
		}
		return nil
	}))
	return texts
}
