package stage_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/adapters/stage"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// port is the worker's file port: it serves "cache" and "spec", answers
// "absent" with 404, "refused" with 403 and "changed" with 422, as it answers
// an input that does not match its stamp, fails "busy" once with 503, and
// takes every PUT.
type port struct {
	busy atomic.Int32
	got  map[string]string
}

func (p *port) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/files/")
	if r.Method == http.MethodPut {
		data, _ := io.ReadAll(r.Body)
		p.got[name] = string(data)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	switch name {
	case "cache":
		_, _ = io.WriteString(w, "cache bytes")
	case "spec":
		_, _ = io.WriteString(w, "spec bytes")
	case "absent":
		http.Error(w, "no file", http.StatusNotFound)
	case "refused":
		http.Error(w, "only a pod of Job x may use its links", http.StatusForbidden)
	case "changed":
		http.Error(w, "the input does not match its stamp", http.StatusUnprocessableEntity)
	case "busy":
		if p.busy.Add(1) == 1 {
			http.Error(w, "execution-controller cannot be reached", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("busy bytes"))
	}
}

// quick is a client of the file port that waits a moment between tries.
func quick() *stage.Client {
	return client(func(timing *stage.Timing) { timing.Backoff = time.Millisecond })
}

// client is a client of the file port as a Job's stage steps have it, over
// real TCP, its timing changed by change.
func client(change func(*stage.Timing)) *stage.Client {
	timing := stage.DefaultTiming
	change(&timing)
	return stage.NewClient(timing, (&net.Dialer{}).DialContext)
}

func setup(t *testing.T, files []stage.File) (*port, string) {
	t.Helper()
	p := &port{got: map[string]string{}}
	srv := httptest.NewServer(p)
	t.Cleanup(srv.Close)
	return p, list(t, srv.Listener.Addr().String(), files)
}

// list lists files in the step's environment, each with its link on the file
// port at addr and its place in a new folder, which it returns.
func list(t *testing.T, addr string, files []stage.File) string {
	t.Helper()
	dir := t.TempDir()
	for i := range files {
		files[i].URL = "http://" + addr + "/files/" + files[i].URL
		files[i].Path = filepath.Join(dir, files[i].Path)
	}
	t.Setenv(stage.Env, stage.Encode(files))
	return dir
}

// openLater serves handler on a port that blocks every connection until after
// has passed: before then each fails at once, as one the cluster's network
// answers with an error. It returns the port's address.
func openLater(t *testing.T, after time.Duration, handler http.Handler) string {
	t.Helper()
	addr := closedPort(t)
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	opened := time.AfterFunc(after, func() {
		l, err := net.Listen("tcp", addr)
		if assert.NoError(t, err) {
			_ = srv.Serve(l)
		}
	})
	t.Cleanup(func() {
		opened.Stop()
		_ = srv.Close()
	})
	return addr
}

// within is a context that ends after limit, so a step that waits longer than
// its test allows fails the test.
func within(t *testing.T, limit time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	t.Cleanup(cancel)
	return ctx
}

// longBackoff makes the wait after an answer or a broken transfer a minute, so
// a step that waited so after a blocked connection would outlast its test.
func longBackoff(timing *stage.Timing) { timing.Backoff = time.Minute }

func TestStageInStagesEachInputAndSaysWhatBecameOfIt(t *testing.T) {
	_, dir := setup(t, []stage.File{
		{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack", Optional: true},
		{ID: "overlay", URL: "absent", Path: "overlay.tar", Optional: true},
		{ID: "retried", URL: "busy", Path: "busy.bin"},
	})
	var out bytes.Buffer
	require.NoError(t, quick().In(context.Background(), &out))

	data, err := os.ReadFile(filepath.Join(dir, "partial_parse.msgpack")) //nolint:gosec // G304: a file under the test's own temporary folder.
	require.NoError(t, err)
	assert.Equal(t, "cache bytes", string(data))
	info, err := os.Stat(filepath.Join(dir, "partial_parse.msgpack"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o666), info.Mode().Perm(), "the team container's own user may rewrite it")
	_, err = os.Stat(filepath.Join(dir, "overlay.tar"))
	assert.ErrorIs(t, err, os.ErrNotExist)

	assert.Equal(t, []attempt.FileEnd{
		{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged},
		{File: "overlay", State: pkgmodel.WorkerFileStateAbsent},
		{File: "retried", State: pkgmodel.WorkerFileStateStaged},
	}, printedFiles(t, out.String()))
}

// A required input that cannot be staged fails the step, so no container that
// reads it runs without it; an optional one only says why.
func TestStageInFailsOnARequiredInputItCouldNotStage(t *testing.T) {
	setup(t, []stage.File{
		{ID: "parse-cache", URL: "refused", Path: "partial_parse.msgpack", Optional: true},
		{ID: "compiled-sql", URL: "absent", Path: "compiled.sql"},
	})
	var out bytes.Buffer
	err := quick().In(context.Background(), &out)
	require.ErrorContains(t, err, "compiled-sql")
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 2)
	assert.Equal(t, pkgmodel.WorkerFileStateFailed, ends[0].State)
	assert.Contains(t, ends[0].Detail, "only a pod of Job x may use its links")
	assert.Equal(t, pkgmodel.WorkerFileStateAbsent, ends[1].State)
}

// An input the worker refuses because it does not match its stamp is printed
// refused, with the worker's reason, and never tried again: an optional one
// is left out, and a required one fails the step.
func TestStageInPrintsAnInputThatDoesNotMatchItsStampAsRefused(t *testing.T) {
	_, dir := setup(t, []stage.File{
		{ID: "parse-cache", URL: "changed", Path: "partial_parse.msgpack", Optional: true},
		{ID: "candidate", URL: "spec", Path: "compiled.sql"},
	})
	var out bytes.Buffer
	require.NoError(t, quick().In(context.Background(), &out), "an optional input that does not match is left out")
	_, err := os.Stat(filepath.Join(dir, "partial_parse.msgpack"))
	assert.ErrorIs(t, err, os.ErrNotExist)
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 2)
	assert.Equal(t, pkgmodel.WorkerFileStateRefused, ends[0].State)
	assert.Contains(t, ends[0].Detail, "the input does not match its stamp")
	assert.Equal(t, pkgmodel.WorkerFileStateStaged, ends[1].State)

	setup(t, []stage.File{{ID: "candidate", URL: "changed", Path: "compiled.sql"}})
	out.Reset()
	require.ErrorContains(t, quick().In(context.Background(), &out), "candidate")
	ends = printedFiles(t, out.String())
	require.Len(t, ends, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateRefused, ends[0].State)
}

func TestStageOutHandsOverEachOutputAndNamesTheOnesNotWritten(t *testing.T) {
	p, dir := setup(t, []stage.File{
		{ID: "manifest", URL: "manifest", Path: "manifest.json"},
		{ID: "extras", URL: "extras", Path: "extras.json"},
	})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0o600))
	var out bytes.Buffer
	require.NoError(t, quick().Out(context.Background(), &out))

	assert.Equal(t, map[string]string{"manifest": "{}"}, p.got)
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 1)
	assert.Equal(t, "extras", ends[0].File)
	assert.True(t, ends[0].Output)
	assert.Equal(t, pkgmodel.WorkerFileStateAbsent, ends[0].State, "the containers did not write it")
	assert.Equal(t, "the containers did not write "+filepath.Join(dir, "extras.json"), ends[0].Detail)
}

// The network of a new pod blocks its connections until it knows the pod's
// address. The step tries again a moment after each blocked connection, so it
// stages the file soon after the file port opens to it.
func TestStageInStagesAFileSoonAfterTheFilePortOpens(t *testing.T) {
	dir := list(t, openLater(t, 500*time.Millisecond, &port{}), []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	start := time.Now()
	var out bytes.Buffer
	require.NoError(t, client(longBackoff).In(within(t, 10*time.Second), &out))
	assert.Less(t, time.Since(start), 1500*time.Millisecond, "within a second of the port's opening")

	data, err := os.ReadFile(filepath.Join(dir, "partial_parse.msgpack")) //nolint:gosec // G304: a file under the test's own temporary folder.
	require.NoError(t, err)
	assert.Equal(t, "cache bytes", string(data))
	assert.Equal(t, []attempt.FileEnd{{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}}, printedFiles(t, out.String()))
}

// A file port that never opens fails the file once the step has tried for its
// limit, however many of its tries of the worker are left, and the line it
// prints says why the last connection did not open.
func TestStageInGivesUpOnAFilePortThatNeverOpens(t *testing.T) {
	list(t, closedPort(t), []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack", Optional: true}})
	step := client(func(timing *stage.Timing) {
		longBackoff(timing)
		timing.GiveUp = 300 * time.Millisecond
	})
	start := time.Now()
	var out bytes.Buffer
	require.NoError(t, step.In(within(t, 10*time.Second), &out), "an optional input is left out")
	assert.GreaterOrEqual(t, time.Since(start), 300*time.Millisecond)
	assert.Less(t, time.Since(start), 5*time.Second)
	ends := printedFiles(t, out.String())
	require.Len(t, ends, 1)
	assert.Equal(t, pkgmodel.WorkerFileStateFailed, ends[0].State)
	assert.Contains(t, ends[0].Detail, "no connection to the worker's file port opened in 300ms")
	assert.Contains(t, ends[0].Detail, "connection refused", "why the last connection did not open")
}

// silentPort opens connections as a network that silently drops what it
// blocks: dial n (from 1) opens only when it may take at least needs(n),
// after which it connects over real TCP, and otherwise gets no answer and
// times out at its deadline, as net.Dialer does. It stands in for the
// cluster's network, which drops a new pod's packets until it knows the pod's
// address: a loopback connection never loses a packet, and an address that
// never answers does not open after a chosen number of connections.
func silentPort(needs func(n int) time.Duration) stage.DialFunc {
	var dials atomic.Int32
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		deadline, _ := ctx.Deadline()
		if need := needs(int(dials.Add(1))); time.Until(deadline) >= need {
			time.Sleep(need)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
		time.Sleep(time.Until(deadline))
		return nil, &net.OpError{Op: "dial", Net: network, Err: os.ErrDeadlineExceeded}
	}
}

// A network plugin may drop what it blocks without an answer. The step gives
// each connection only a moment to open before it tries another, so two that
// get no answer do not keep it from its file.
func TestStageInTriesAgainAConnectionThatGetsNoAnswer(t *testing.T) {
	setup(t, []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	timing := stage.DefaultTiming
	longBackoff(&timing)
	dial := silentPort(func(n int) time.Duration {
		if n <= 2 {
			return time.Hour
		}
		return 0
	})
	var out bytes.Buffer
	require.NoError(t, stage.NewClient(timing, dial).In(within(t, 10*time.Second), &out))
	assert.Equal(t, []attempt.FileEnd{{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}}, printedFiles(t, out.String()))
}

// A connection that takes longer than the first wait to open, for a slow name
// lookup, still opens: the wait doubles after each that got no answer.
func TestStageInWaitsLongerForAConnectionThatOpensSlowly(t *testing.T) {
	setup(t, []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	timing := stage.DefaultTiming
	longBackoff(&timing)
	dial := silentPort(func(int) time.Duration { return 700 * time.Millisecond })
	var out bytes.Buffer
	require.NoError(t, stage.NewClient(timing, dial).In(within(t, 10*time.Second), &out))
	assert.Equal(t, []attempt.FileEnd{{File: "parse-cache", State: pkgmodel.WorkerFileStateStaged}}, printedFiles(t, out.String()))
}

// The wait for a connection stops doubling at its maximum, so a network that
// stays silent for a while still gets many tries before the step gives up:
// here the sixth opens after 450 ms of waits, which without the maximum would
// take 1.55 seconds, past the limit of 1.2.
func TestTheWaitForAConnectionStopsGrowingAtItsMaximum(t *testing.T) {
	setup(t, []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	timing := stage.DefaultTiming
	timing.ConnectEvery, timing.ConnectWait, timing.MaxConnectWait = time.Millisecond, 50*time.Millisecond, 100*time.Millisecond
	timing.GiveUp = 1200 * time.Millisecond
	dial := silentPort(func(n int) time.Duration {
		if n <= 5 {
			return time.Hour
		}
		return 0
	})
	var out bytes.Buffer
	require.NoError(t, stage.NewClient(timing, dial).In(within(t, 10*time.Second), &out), out.String())
}

// busyPort answers its first busy requests with 503 and every later one with
// the file, and keeps when each request came.
type busyPort struct {
	busy int
	mu   sync.Mutex
	came []time.Time
}

func (p *busyPort) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.came = append(p.came, time.Now())
	if len(p.came) <= p.busy {
		http.Error(w, "too many transfers", http.StatusServiceUnavailable)
		return
	}
	_, _ = io.WriteString(w, "cache bytes")
}

// The worker's own answer that it is busy gets the long waits, 1 second and
// then 2, also right after blocked connections: only a connection that did not
// open is tried again at once.
func TestStageInWaitsASecondAndThenTwoAfterABusyAnswer(t *testing.T) {
	p := &busyPort{busy: 2}
	list(t, openLater(t, 300*time.Millisecond, p), []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	var out bytes.Buffer
	require.NoError(t, client(func(*stage.Timing) {}).In(within(t, 20*time.Second), &out))
	require.Len(t, p.came, 3)
	assert.GreaterOrEqual(t, p.came[1].Sub(p.came[0]), time.Second)
	assert.GreaterOrEqual(t, p.came[2].Sub(p.came[1]), 2*time.Second)
}

// Blocked connections use none of the 5 tries: after more than 5 of them the
// step still takes four busy answers and stages the file at the fifth try, and
// a fifth busy answer fails it.
func TestBlockedConnectionsUseNoneOfTheTriesOfTheWorker(t *testing.T) {
	for busy, want := range map[int]pkgmodel.WorkerFileState{4: pkgmodel.WorkerFileStateStaged, 5: pkgmodel.WorkerFileStateFailed} {
		p := &busyPort{busy: busy}
		list(t, openLater(t, 800*time.Millisecond, p), []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack", Optional: true}})
		var out bytes.Buffer
		require.NoError(t, quick().In(within(t, 10*time.Second), &out))
		ends := printedFiles(t, out.String())
		require.Len(t, ends, 1)
		assert.Equal(t, want, ends[0].State, "after %d busy answers", busy)
		assert.Len(t, p.came, 5)
	}
}

// The stage-out step hands its file over soon after the file port opens to it,
// as the stage-in step reads one.
func TestStageOutHandsOverAFileSoonAfterTheFilePortOpens(t *testing.T) {
	p := &port{got: map[string]string{}}
	dir := list(t, openLater(t, 500*time.Millisecond, p), []stage.File{{ID: "manifest", URL: "manifest", Path: "manifest.json"}})
	require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{}"), 0o600))
	start := time.Now()
	var out bytes.Buffer
	require.NoError(t, client(longBackoff).Out(within(t, 10*time.Second), &out))
	assert.Less(t, time.Since(start), 1500*time.Millisecond, "within a second of the port's opening: %s", out.String())
	assert.Empty(t, printedFiles(t, out.String()), "every output was handed over")
	assert.Equal(t, map[string]string{"manifest": "{}"}, p.got)
}

// A step that is stopped while its connections are blocked ends at once.
func TestAStoppedStepEndsWhileItsConnectionsAreBlocked(t *testing.T) {
	list(t, closedPort(t), []stage.File{{ID: "parse-cache", URL: "cache", Path: "partial_parse.msgpack"}})
	start := time.Now()
	require.Error(t, client(longBackoff).In(within(t, 200*time.Millisecond), io.Discard))
	assert.Less(t, time.Since(start), 5*time.Second)
}

func TestAStepWithNoListOfFilesFails(t *testing.T) {
	t.Setenv(stage.Env, "")
	require.Error(t, quick().In(context.Background(), io.Discard))
	require.Error(t, quick().Out(context.Background(), io.Discard))
}

// printedFiles reads the files a stage step's log says what became of.
func printedFiles(t *testing.T, log string) []attempt.FileEnd {
	t.Helper()
	files, err := attempt.PrintedFiles(strings.NewReader(log))
	require.NoError(t, err)
	return files
}
