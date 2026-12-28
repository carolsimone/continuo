package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The page asks for the live output of an attempt every two seconds until
// execution-controller knows the attempt, which it does once the attempt's Run has
// reached it. A test does the same for at most outputUnknownFor.
const (
	outputRetryEvery = 2 * time.Second
	outputUnknownFor = 2 * time.Minute
)

// outputFrame is one frame of the ui's live output socket.
type outputFrame struct {
	Type      string `json:"type"`
	Cursor    string `json:"cursor"`
	Container string `json:"container"`
	Offset    uint64 `json:"offset"`
	Data      string `json:"data"`
	Status    string `json:"status"`
	Up        bool   `json:"up"`
	ExitCode  int32  `json:"exit_code"`
	Code      string `json:"code"`
	Message   string `json:"message"`

	// Of a numbers frame: the attempt's live numbers. A number nobody measured is nil.
	Stage                     string `json:"stage"`
	MemoryBytes               *int64 `json:"memory_bytes"`
	MemoryPeakBytes           *int64 `json:"memory_peak_bytes"`
	CPUTimeMilliseconds       *int64 `json:"cpu_time_milliseconds"`
	RuntimeStartMilliseconds  *int64 `json:"runtime_start_milliseconds"`
	WarehouseTimeMilliseconds *int64 `json:"warehouse_time_milliseconds"`
	RuntimeWorkMilliseconds   *int64 `json:"runtime_work_milliseconds"`
	Waiting                   *struct {
		Position     int64   `json:"position"`
		Kind         string  `json:"kind"`
		Milliseconds float64 `json:"milliseconds"`
	} `json:"waiting"`
	QueryTotals []struct {
		Count int64 `json:"count"`
	} `json:"query_totals"`
	// Of a queries frame: the queries that ended so far.
	Queries []struct {
		Position int64  `json:"position"`
		Kind     string `json:"kind"`
	} `json:"queries"`

	// text is the frame as it came.
	text string
}

// outputSocket is a viewer's live output socket, opened as the page opens it.
type outputSocket struct {
	address, origin string
	conn            *websocket.Conn
}

// openAttemptOutput opens the ui's live output socket for attempt attempt of
// the task, from the cursor after when it is set.
func openAttemptOutput(t *testing.T, taskID string, attempt int, after string) *outputSocket {
	t.Helper()
	base := getEnv("UI_HTTP_BASE", "http://ui:8090")
	u, err := url.Parse(base)
	require.NoError(t, err, "UI_HTTP_BASE %q is not a valid URL", base)
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	u.Path = "/ws/attempt-output"
	q := url.Values{"task": {taskID}, "attempt": {strconv.Itoa(attempt)}}
	if after != "" {
		q.Set("after", after)
	}
	u.RawQuery = q.Encode()
	s := &outputSocket{address: u.String(), origin: base}
	s.dial(t)
	return s
}

func (s *outputSocket) dial(t *testing.T) {
	t.Helper()
	conn, resp, err := (&websocket.Dialer{HandshakeTimeout: 10 * time.Second}).Dial(s.address, http.Header{"Origin": []string{s.origin}})
	require.NoError(t, err, "WebSocket dial to %s failed", s.address)
	if resp != nil {
		resp.Body.Close()
	}
	t.Cleanup(func() { conn.Close() })
	s.conn = conn
}

// read reads frames until done says the frames read so far are enough, or until the
// deadline, and returns every frame read. It opens the socket again while the first frame
// is the error not_found, for at most outputUnknownFor, and fails on every other error
// frame.
func (s *outputSocket) read(t *testing.T, deadline time.Duration, done func([]outputFrame) bool) []outputFrame {
	t.Helper()
	start := time.Now()
	var frames []outputFrame
	for !done(frames) {
		require.NoError(t, s.conn.SetReadDeadline(start.Add(deadline)))
		_, raw, err := s.conn.ReadMessage()
		require.NoError(t, err, "reading the live output, %d frames so far", len(frames))
		f := outputFrame{text: string(raw)}
		require.NoError(t, json.Unmarshal(raw, &f), "frame %s", raw)
		if f.Code == "not_found" && len(frames) == 0 && time.Since(start) < outputUnknownFor {
			time.Sleep(outputRetryEvery)
			s.dial(t)
			continue
		}
		require.NotEqual(t, "error", f.Type, "error frame %s: %s", f.Code, f.Message)
		frames = append(frames, f)
	}
	return frames
}

// printedText is the text of every printed frame of the container, joined.
func printedText(t *testing.T, frames []outputFrame, container string) string {
	t.Helper()
	var b strings.Builder
	for _, f := range frames {
		if f.Type == "printed" && f.Container == container {
			data, err := base64.StdEncoding.DecodeString(f.Data)
			require.NoError(t, err)
			b.Write(data)
		}
	}
	return b.String()
}

// inTheLongQuery returns the numbers frames that say that the attempt waits for the one
// long query of the deadline fixture, which creates its table. No other query of dbt's that
// creates something takes two seconds.
func inTheLongQuery(frames []outputFrame) []outputFrame {
	var waiting []outputFrame
	for _, f := range frames {
		if f.Type == "numbers" && f.Waiting != nil && f.Waiting.Kind == "CREATE" && f.Waiting.Milliseconds > 2000 {
			waiting = append(waiting, f)
		}
	}
	return waiting
}

// requireLiveNumbers requires that frames hold the live numbers of an attempt that waits
// for the deadline fixture's long query: the stage it is in, what its main container uses,
// how its time splits up so far, a time of that query which grows from frame to frame, and
// the queries that ended before it, as many as the numbers count, by their kind alone.
func requireLiveNumbers(t *testing.T, frames []outputFrame) {
	t.Helper()
	waiting := inTheLongQuery(frames)
	require.GreaterOrEqual(t, len(waiting), 2)
	first, last := waiting[0], waiting[len(waiting)-1]
	assert.Equal(t, string(model.AttemptStageWarehouseTime), last.Stage)
	assert.Greater(t, last.Waiting.Milliseconds, first.Waiting.Milliseconds, "the time the query has run")

	for name, n := range map[string]*int64{
		"the memory now": last.MemoryBytes, "the CPU time": last.CPUTimeMilliseconds,
		"the runtime start": last.RuntimeStartMilliseconds, "the runtime work": last.RuntimeWorkMilliseconds,
	} {
		if assert.NotNil(t, n, "%s: %s", name, last.text) {
			assert.Positive(t, *n, name)
		}
	}
	require.NotNil(t, last.MemoryPeakBytes, last.text)
	assert.GreaterOrEqual(t, *last.MemoryPeakBytes, *last.MemoryBytes, "the memory peak so far")
	require.NotNil(t, last.WarehouseTimeMilliseconds, last.text)
	assert.GreaterOrEqual(t, *last.WarehouseTimeMilliseconds, int64(last.Waiting.Milliseconds), "the warehouse time holds the query that runs")

	var listed outputFrame
	for _, f := range frames {
		if f.Type == "queries" {
			listed = f
		}
		if f.Type == "queries" || f.Type == "numbers" {
			assert.NotContains(t, f.text, "pg_sleep", "the text of a query")
		}
	}
	require.NotEmpty(t, listed.Queries, "dbt asks the warehouse for its tables before it creates one")
	for i, q := range listed.Queries {
		assert.EqualValues(t, i+1, q.Position, "the queries in the order they were sent")
		assert.Contains(t, nodetelemetry.DBOperationNameValues, q.Kind, "the kind of query %d", q.Position)
	}
	var ended int64
	for _, kind := range last.QueryTotals {
		ended += kind.Count
	}
	assert.Len(t, listed.Queries, int(ended), "the list holds every query the numbers count")
	assert.Equal(t, ended+1, last.Waiting.Position, "the query that runs is the next one")
}

// requireRunPageNumbers requires that the read the run page makes of its run gives the live
// numbers of the attempt a, the only one that runs: the same as the viewer's socket gives of
// the same moment, with the queries of its last queries frame. frames is what the viewer read
// so far, in the long query. The page reads right after each numbers frame until both have the
// numbers of one moment: the pod can tell new ones in between, and run-controller, which says
// which attempts of a run run, can learn it after execution-controller, so the page can have
// none at first. It never has another attempt.
func requireRunPageNumbers(t *testing.T, a runningAttempt, viewer *outputSocket, frames []outputFrame) {
	t.Helper()
	address := getEnv("UI_HTTP_BASE", "http://ui:8090") + "/api/runs/" + a.runID.String() + "/live-numbers"
	fieldsOf := func(f outputFrame) map[string]any {
		var fields map[string]any
		require.NoError(t, json.Unmarshal([]byte(f.text), &fields))
		return fields
	}

	var onPage, inFrame map[string]any
	more := viewer.read(t, time.Minute, func(fs []outputFrame) bool {
		if len(fs) == 0 || fs[len(fs)-1].Type != "numbers" {
			return false
		}
		attempts, _ := mustGetJSON(t, address)["attempts"].([]any)
		if len(attempts) == 0 {
			t.Log("the run page has no live numbers yet")
			return false
		}
		require.Len(t, attempts, 1, "only one attempt of the run runs")
		onPage, inFrame = attempts[0].(map[string]any), fieldsOf(fs[len(fs)-1])
		return onPage["at"] == inFrame["at"]
	})

	want := map[string]any{"task_id": a.taskID.String(), "attempt": 0.0}
	for _, f := range append(frames, more...) {
		if f.Type == "queries" {
			want["queries"] = fieldsOf(f)["queries"]
		}
	}
	delete(inFrame, "type")
	maps.Copy(want, inFrame)
	assert.Equal(t, want, onPage)
}

// A running node's output reaches a viewer of the ui's live output socket
// while it runs: the worker's acceptance, its container's start and the line
// dbt prints as the model starts, and beside them the attempt's live numbers,
// all before the attempt ends. The run page reads the same numbers. A viewer that connects again from its last
// cursor gets nothing it holds, and once the attempt ends the socket says how
// its container and the attempt ended.
func TestE2E_LiveOutput_ARunningNodesOutputReachesTheViewer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	clients := setupClients(t, ctx)
	defer cleanupTestData(t, ctx, clients, deadlineScheduleName)
	defer endDeadlineQuery(t, clients)
	verifyComponentsHealthy(t)
	verifyK8sAvailable(t, ctx)

	a := startRunningAttempt(t, ctx, clients)
	viewer := openAttemptOutput(t, a.taskID.String(), 0, "")
	frames := viewer.read(t, 3*time.Minute, func(fs []outputFrame) bool {
		return strings.Contains(printedText(t, fs, "dbt-job"), "START sql table model") && len(inTheLongQuery(fs)) >= 2
	})
	var accepted, started, up bool
	for _, f := range frames {
		accepted = accepted || f.Type == "accepted"
		started = started || (f.Type == "container_started" && f.Container == "dbt-job")
		up = up || (f.Type == "connection" && f.Up)
	}
	require.True(t, accepted, "the worker's acceptance")
	require.True(t, started, "the container's start")
	require.True(t, up, "the worker's connection is up")
	require.Contains(t, printedText(t, frames, "dbt-job"), deadlineTable, "the model's START line names it")
	requireLiveNumbers(t, frames)
	requireRunPageNumbers(t, a, viewer, frames)
	var status string
	require.NoError(t, clients.executionDB.GetContext(ctx, &status,
		`SELECT status FROM deployments WHERE id = $1`, a.deployment))
	require.Equal(t, "running", status, "the output and the numbers arrived while the attempt ran")

	last := ""
	seen := map[string]bool{}
	for _, f := range frames {
		if f.Cursor != "" {
			last, seen[f.Cursor] = f.Cursor, true
		}
	}
	again := openAttemptOutput(t, a.taskID.String(), 0, last)
	endDeadlineQuery(t, clients)
	rest := again.read(t, 5*time.Minute, func(fs []outputFrame) bool {
		return len(fs) > 0 && fs[len(fs)-1].Type == "ended"
	})
	ended := false
	for _, f := range rest {
		require.False(t, seen[f.Cursor], "an entry the viewer held came again: %s", f.Cursor)
		ended = ended || (f.Type == "container_ended" && f.Container == "dbt-job" && f.ExitCode != 0)
	}
	require.True(t, ended, "the container's end, with dbt's failing exit code")
	require.Equal(t, "failed", rest[len(rest)-1].Status, "the attempt's end")
}
