package main

import (
	"encoding/json"
	"flag"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
)

// dbtLogs holds the recorded logs, a folder for each: the log itself, the
// versions of dbt's packages that wrote it (versions.txt), and what the last
// send tells of it (last-send.txt). record.sh there writes the first two.
const dbtLogs = "testdata/dbt-logs"

var updateLogs = flag.Bool("update", false, "record the logs under "+dbtLogs+" again whose versions of dbt have moved, which needs Docker, and rewrite what the last send tells of every log")

// lockedPackage is a package of dbt in a uv.lock.
var lockedPackage = regexp.MustCompile(`name = "(dbt-[^"]+)"\nversion = "([^"]+)"`)

// recordedLog is a log under dbtLogs. It was recorded with the versions that
// pinned finds in the file pins, a path from the repository's root.
type recordedLog struct {
	name, pins string
	pinned     *regexp.Regexp
}

var recordedLogs = []recordedLog{
	{"postgres", "dbt/base/Dockerfile", regexp.MustCompile(`"(dbt-[^"=]+)==([^"]+)"`)},
	{"trino", "tests/trino-seed-load/uv.lock", lockedPackage},
	{"duckdb", "tests/duckdb-seed-load/uv.lock", lockedPackage},
	{"postgres-oldest", "deploy/dbt-image-contract.md", regexp.MustCompile(`(dbt-core) ([0-9.]+) or later`)},
}

// file is the path of the file name of the log.
func (l recordedLog) file(name string) string { return filepath.Join(dbtLogs, l.name, name) }

// moved are the pinned versions the log was not recorded with, each as
// PACKAGE==VERSION.
func (l recordedLog) moved(t *testing.T) []string {
	t.Helper()
	pins, err := os.ReadFile(filepath.Join("..", "..", "..", l.pins))
	require.NoError(t, err)
	recorded, err := os.ReadFile(l.file("versions.txt"))
	if err != nil {
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	pinned := l.pinned.FindAllStringSubmatch(string(pins), -1)
	require.NotEmpty(t, pinned, "%s pins no version of dbt", l.pins)
	var moved []string
	for _, p := range pinned {
		if version := p[1] + "==" + p[2]; !slices.Contains(lines(string(recorded)), version) {
			moved = append(moved, version)
		}
	}
	return moved
}

// Each recorded log is of a real dbt that built the project beside it: a seed
// of 3 rows, two tables of it, a test, and a table that fails. dbt writes it
// here once more, each line at its time.
func TestTheLastSendTellsWhatARecordedLogOfDbtHolds(t *testing.T) {
	t.Parallel()
	for _, recorded := range recordedLogs {
		t.Run(recorded.name, func(t *testing.T) {
			t.Parallel()
			if *updateLogs && len(recorded.moved(t)) != 0 {
				record := exec.Command("sh", filepath.Join(dbtLogs, "record.sh"), recorded.name) //nolint:gosec // G204: the package's own script
				out, err := record.CombinedOutput()
				require.NoError(t, err, "%s", out)
			}
			require.Empty(t, recorded.moved(t), "%s pins other versions than %s was recorded with: run this test with -update", recorded.pins, recorded.file("dbt.log"))

			dbt := startDbt(t)
			from, events := dbt.replay(recorded.file("dbt.log"))
			last := dbt.end()

			told := strings.Join(last.told(t, from, dbt.started.Add(dbt.until)), "\n") + "\n"
			if *updateLogs {
				require.NoError(t, os.WriteFile(recorded.file("last-send.txt"), []byte(told), 0o600))
			}
			want, err := os.ReadFile(recorded.file("last-send.txt"))
			require.NoError(t, err)
			assert.Equal(t, string(want), told)

			// This holds for every engine and version, so -update cannot hide it.
			queries := last.queries(t, from)
			having := func(part string) []string {
				return slices.DeleteFunc(slices.Clone(queries), func(q string) bool { return !strings.Contains(q, part) })
			}
			assert.Contains(t, told, "\ncode start at ")
			assert.Len(t, queries, events["SQLQuery"])
			assert.NotEmpty(t, having("before the code start"))
			assert.Len(t, having(", 3 rows"), 3, "the seed and the two tables")
			require.Len(t, having(", failed"), 1)
			assert.Regexp(t, `^\d+ CREATE at \S+ for \S+, failed$`, having(", failed")[0])
			require.NotEmpty(t, dbt.port.to(nodetelemetry.PortMetricsPath))
			for _, s := range dbt.port.all() {
				texts := slices.Concat(textsIn(t, s.metrics), textsIn(t, s.spans))
				assert.Subset(t, namesOfTheSpanList, texts, "a request holds a text that is none of the span list's, such as SQL")
			}
		})
	}
}

// replay has dbt write the log at path once more, as if it started now: each
// line at its time, and with the new time in it. It returns the time of the
// first line, and how many events of each name the log has.
func (n *dbtNode) replay(path string) (time.Time, map[string]int) {
	n.pod.t.Helper()
	recorded, err := os.ReadFile(path) //nolint:gosec // G304: a log of this package's testdata
	require.NoError(n.pod.t, err)
	n.events = nil // The recorded log has the version of its own dbt.
	from, first, events := time.Now().UTC().Truncate(time.Microsecond), time.Time{}, map[string]int{}
	for line := range strings.Lines(string(recorded)) {
		var event struct {
			Info struct {
				Name string `json:"name"`
				At   string `json:"ts"`
			} `json:"info"`
		}
		require.NoError(n.pod.t, json.Unmarshal([]byte(line), &event))
		written, err := time.Parse(dbtTime, event.Info.At)
		require.NoError(n.pod.t, err)
		if first.IsZero() {
			first = written
		}
		at := from.Add(written.Sub(first))
		time.Sleep(time.Until(at))
		n.append([]byte(strings.ReplaceAll(line, event.Info.At, at.Format(dbtTime))))
		n.until = max(n.until, at.Sub(n.started))
		events[event.Info.Name]++
	}
	return from, events
}

// namesOfTheSpanList are the texts a request can hold for a dbt node, with the
// units of the numbers.
var namesOfTheSpanList = slices.Concat(nodetelemetry.DBOperationNameValues, []string{
	nodetelemetry.MetricContainerMemoryWorkingSet, nodetelemetry.MetricMemoryPeak, "By", nodetelemetry.MetricContainerCPUTime, "s",
	nodetelemetry.SpanRuntime, nodetelemetry.EventNodeCodeStart, nodetelemetry.EventQueryTotals,
	nodetelemetry.AttrLastSend, nodetelemetry.AttrMachineClockOffset,
	nodetelemetry.AttrNodeRuntime, nodetelemetry.NodeRuntimeDbt,
	nodetelemetry.AttrRuntimeStartTime, nodetelemetry.AttrWarehouseTime, nodetelemetry.AttrRuntimeWorkTime,
	nodetelemetry.AttrQueryCount, nodetelemetry.AttrQueryTime, nodetelemetry.AttrQueryRows,
	nodetelemetry.AttrDBOperationName, nodetelemetry.AttrQueryPosition, nodetelemetry.AttrQueryBeforeCodeStart,
	nodetelemetry.AttrDBResponseReturnedRows, nodetelemetry.AttrErrorType, nodetelemetry.ErrorTypeOther,
})

// textsIn are the texts in every field of message.
func textsIn(t *testing.T, message proto.Message) []string {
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
