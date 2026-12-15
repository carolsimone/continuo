package e2e

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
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
}

// dialAttemptOutput opens the ui's live output socket for attempt attempt of
// the task, from the cursor after when it is set.
func dialAttemptOutput(t *testing.T, taskID string, attempt int, after string) *websocket.Conn {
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
	conn, resp, err := (&websocket.Dialer{HandshakeTimeout: 10 * time.Second}).Dial(u.String(), http.Header{"Origin": []string{base}})
	require.NoError(t, err, "WebSocket dial to %s failed", u.String())
	if resp != nil {
		resp.Body.Close()
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// readOutput reads frames until done says the frames read so far are
// enough, or until the deadline; it fails on an error frame and returns
// every frame read.
func readOutput(t *testing.T, conn *websocket.Conn, deadline time.Duration, done func([]outputFrame) bool) []outputFrame {
	t.Helper()
	var frames []outputFrame
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(deadline)))
	for !done(frames) {
		_, raw, err := conn.ReadMessage()
		require.NoError(t, err, "reading the live output, %d frames so far", len(frames))
		var f outputFrame
		require.NoError(t, json.Unmarshal(raw, &f), "frame %s", raw)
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

// A running node's output reaches a viewer of the ui's live output socket
// while it runs: the worker's acceptance, its container's start and the line
// dbt prints as the model starts, all before the attempt ends. A viewer that
// connects again from its last cursor gets nothing it holds, and once the
// attempt ends the socket says how its container and the attempt ended.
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
	conn := dialAttemptOutput(t, a.taskID.String(), 0, "")
	frames := readOutput(t, conn, 3*time.Minute, func(fs []outputFrame) bool {
		return strings.Contains(printedText(t, fs, "dbt-job"), "START sql table model")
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
	var status string
	require.NoError(t, clients.executionDB.GetContext(ctx, &status,
		`SELECT status FROM deployments WHERE id = $1`, a.deployment))
	require.Equal(t, "running", status, "the output arrived while the attempt ran")

	last := ""
	seen := map[string]bool{}
	for _, f := range frames {
		if f.Cursor != "" {
			last, seen[f.Cursor] = f.Cursor, true
		}
	}
	again := dialAttemptOutput(t, a.taskID.String(), 0, last)
	endDeadlineQuery(t, clients)
	rest := readOutput(t, again, 5*time.Minute, func(fs []outputFrame) bool {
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
