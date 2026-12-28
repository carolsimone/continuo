package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// otherSpans is a line with spans, none of which the Python runtime writes: it
// gives each query its kind, each span its start and its end, and a query it sends
// the trace id its end has too.
const otherSpans = `{"resourceSpans": [{"scopeSpans": [{"spans": [null, {}, ` +
	`{"name": "SELECT", "startTimeUnixNano": "1766570400000000000", "endTimeUnixNano": "1766570401000000000"}, ` +
	`{"name": "SELECT", "attributes": [{"key": "db.operation.name", "value": {"stringValue": "SELECT"}}]}, ` +
	`{"name": "query sent", "startTimeUnixNano": "1766570400000000000", "endTimeUnixNano": "1766570400000000000", ` +
	`"attributes": [{"key": "continuo.query.kind", "value": {"stringValue": "SELECT"}}]}, ` +
	`{"name": "query sent", "traceId": "5b8efff798038103d269b633813fc60c", "startTimeUnixNano": "1766570400000000000", "endTimeUnixNano": "1766570400000000000"}, ` +
	`{"name": "node code starts"}, ` +
	`{"name": "node code starts", "startTimeUnixNano": "1766570400000000000"}]}]}]}` + "\n"

// Without a file of the runtime that it can read, mask sends the worker the
// runtime span as it is, and neither the node nor its log hears of it.
func TestWithoutAFileOfTheRuntimeThereIsNoBreakdown(t *testing.T) {
	t.Parallel()
	event := func(name, data string) string {
		return `{"info": {"name": "` + name + `", "pid": 8, "thread": "Thread-1", "ts": "2026-12-24T10:00:00.000000Z"}, "data": ` + data + "}\n"
	}
	holds := func(name, text string) func(*testing.T, string) {
		return func(t *testing.T, folder string) {
			require.NoError(t, os.WriteFile(filepath.Join(folder, name), []byte(text), 0o600))
		}
	}
	for name, c := range map[string]struct {
		// folder is the telemetry folder mask is given, in the pod's folder.
		folder string
		write  func(t *testing.T, folder string)
	}{
		// A log in the folder mask runs in is none of its telemetry folder.
		"no telemetry folder": {"", holds("dbt.log", event("MainReportVersion", `{"version": "=1.12.8"}`))},
		"no such folder":      {"telemetry", func(*testing.T, string) {}},
		"no file":             {".", func(*testing.T, string) {}},
		"a log in text":       {".", holds("dbt.log", "10:00:00  Running with dbt=1.12.0\n10:00:01  1 of 1 START sql table model\n")},
		"a log in other JSON": {".", holds("dbt.log", "{\"message\": \"select 1\"}\n[]\n1\n")},
		// It writes the event of a query once the query ended, and none for its
		// answer.
		"a log of dbt v2":     {".", holds("dbt.log", event("MainReportVersion", `{"version": "=2.0.15"}`)+event("NodeExecuting", "{}")+event("SQLQuery", `{"sql": "select 1"}`))},
		"spans in text":       {".", holds(spansFile, "10:00:00  SELECT, 1 row\n10:00:01  node code starts\n")},
		"spans in other JSON": {".", holds(spansFile, "{\"message\": \"select 1\"}\n{\"resourceSpans\": []}\n[]\n1\n")},
		"half a span":         {".", holds(spansFile, "{\"resourceSpans\": [{\"scopeSpans\": [")},
		"other spans":         {".", holds(spansFile, otherSpans)},
		"files that cannot be read": {".", func(t *testing.T, folder string) {
			require.NoError(t, os.Mkdir(filepath.Join(folder, "dbt.log"), 0o700))
			require.NoError(t, os.Mkdir(filepath.Join(folder, spansFile), 0o700))
		}},
		// Who opens a pipe waits until a program writes into it, and who reads one
		// takes the text away from the program that should get it.
		"pipes": {".", func(t *testing.T, folder string) {
			require.NoError(t, syscall.Mkfifo(filepath.Join(folder, "dbt.log"), 0o600))
			require.NoError(t, syscall.Mkfifo(filepath.Join(folder, spansFile), 0o600))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			p, port := newPod(t), newTelemetryPort(t)
			p.writeToken(podToken("one"))
			c.write(t, p.dir)

			r := p.start("exit 3", port.env(), recipe.TelemetryFolderEnv+"="+c.folder)

			assert.Equal(t, 3, r.wait())
			assert.Empty(t, r.stderr.String())
			sends := port.lastSends()
			require.NotEmpty(t, sends)
			sends[0].hasNoBreakdown(t)
		})
	}
}

// The Python runtime creates its file before it writes a span, so an empty file
// says that the node has sent no query. A file with text but without a span of the
// runtime says nothing, so what it said while it was empty no longer counts.
func TestAFileThatTurnsOutToHoldNoSpansSaysNothing(t *testing.T) {
	t.Parallel()
	python := startPython(t)
	python.port.first(func(s *sent) bool { return s.attribute(t, nodetelemetry.AttrNodeRuntime) != nil })
	python.append([]byte("10:00:00  SELECT, 1 row\n"))

	last := python.exit()

	last.hasNoBreakdown(t)
}

// A file with the Python runtime's name but with none of its spans leaves the
// node to dbt.
func TestAFileWithOtherSpansDoesNotHideDbtsLog(t *testing.T) {
	t.Parallel()
	other := startPython(t)
	other.append([]byte(otherSpans))
	dbt := &dbtNode{runtimeNode: other.beside("dbt.log"), pid: 8}
	dbt.version(5*ms, "=1.12.8")
	dbt.query("MainThread", 10*ms, 10*ms, "select 1", "SELECT 1")

	last := dbt.end()

	assert.Equal(t, []string{
		"dbt",
		"runtime start 11ms",
		"warehouse time 10ms",
		"SELECT: 1 queries, 10ms, 1 rows",
		"1 SELECT at 10ms for 10ms, 1 rows, before the code start",
	}, dbt.told(last))
}

// A node has one runtime. What another one writes into the folder counts for
// nothing, such as a dbt that the script of a Python node runs. The telemetry
// process can find the files of both at once, as it does in the first case.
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

// hasNoBreakdown requires the send to tell nothing that comes from a file of the
// node's runtime.
func (s *sent) hasNoBreakdown(t testing.TB) {
	t.Helper()
	runtime, queries := s.allSpans(t)
	assert.Empty(t, queries)
	assert.Empty(t, runtime.GetEvents())
	for _, a := range runtime.GetAttributes() {
		assert.Contains(t, []string{nodetelemetry.AttrLastSend, nodetelemetry.AttrMachineClockOffset}, a.GetKey())
	}
}
