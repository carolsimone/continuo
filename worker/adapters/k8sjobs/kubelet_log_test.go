package k8sjobs_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/logfollowertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errorText is what a kubelet whose machine has no inotify instance left
// writes behind the log it served, in the same answer, before it ends it.
const errorText = "failed to create fsnotify watcher: too many open files"

// logEntryBytes is how much of a line containerd writes into one entry of a
// container's log file.
const logEntryBytes = 16 << 10

// kubeletLogs plays the pod log endpoint as the kubelet answers it, since the
// real API server of the integration tests has no kubelet, and is the adapter
// over it. A read that follows goes on until the container ended; one the
// kubelet cuts serves what was printed, then errorText.
type kubeletLogs struct {
	*k8sjobs.Jobs
	mu      sync.Mutex
	changed *sync.Cond
	logs    map[string]*kubeletLog
}

type kubeletLog struct {
	data   string
	closed bool
	cuts   int
	// breakAt, when set, drops the connection of the next follow once it
	// served that many bytes.
	breakAt int
	// readBreaks is how many of the next reads that do not follow and ask for
	// the whole log drop the connection, each once it served readBreakAt
	// bytes.
	readBreaks, readBreakAt int
	// readCuts is how many of the reads after those end as if the log did,
	// each once it served readCutAt bytes.
	readCuts, readCutAt int
}

func newKubeletLogs(t *testing.T) *kubeletLogs {
	t.Helper()
	k := &kubeletLogs{logs: map[string]*kubeletLog{}}
	k.changed = sync.NewCond(&k.mu)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/namespaces/continuo-jobs/pods/{pod}/log", k.serve)
	k.Jobs = jobsOver(t, mux)
	return k
}

// jobsOver is the adapter over a real client of an API server that answers
// with h.
func jobsOver(t *testing.T, h http.Handler) *k8sjobs.Jobs {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	require.NoError(t, err)
	return k8sjobs.New(cs, goldenSettings(t))
}

// change runs f on the container's log and wakes the reads that wait for it.
func (k *kubeletLogs) change(pod, container string, f func(*kubeletLog)) {
	k.mu.Lock()
	defer k.mu.Unlock()
	f(k.log(pod, container))
	k.changed.Broadcast()
}

func (k *kubeletLogs) log(pod, container string) *kubeletLog {
	key := pod + "/" + container
	if k.logs[key] == nil {
		k.logs[key] = &kubeletLog{}
	}
	return k.logs[key]
}

func (k *kubeletLogs) Write(pod, container, s string) {
	k.change(pod, container, func(l *kubeletLog) { l.data += s })
}

func (k *kubeletLogs) Close(pod, container string) {
	k.change(pod, container, func(l *kubeletLog) { l.closed = true })
}

func (k *kubeletLogs) CutFollows(pod, container string, n int) {
	k.change(pod, container, func(l *kubeletLog) { l.cuts = n })
}

func (k *kubeletLogs) BreakFollow(pod, container string, at int) {
	k.change(pod, container, func(l *kubeletLog) { l.breakAt = at })
}

func (k *kubeletLogs) BreakReads(pod, container string, at, n int) {
	k.change(pod, container, func(l *kubeletLog) { l.readBreakAt, l.readBreaks = at, n })
}

func (k *kubeletLogs) CutReads(pod, container string, at, n int) {
	k.change(pod, container, func(l *kubeletLog) { l.readCutAt, l.readCuts = at, n })
}

func (k *kubeletLogs) serve(w http.ResponseWriter, r *http.Request) {
	stop := func() bool { return r.Context().Err() != nil }
	defer r.Body.Close() //nolint:errcheck // a GET has no body
	k.mu.Lock()
	defer k.mu.Unlock()
	l := k.log(r.PathValue("pod"), r.URL.Query().Get("container"))
	if r.URL.Query().Get("follow") != "true" {
		data := l.data
		if n, err := strconv.Atoi(r.URL.Query().Get("tailLines")); err == nil {
			data = lastEntries(data, n)
		} else if l.readBreaks > 0 {
			l.readBreaks--
			_, _ = io.WriteString(w, data[:l.readBreakAt])
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		} else if l.readCuts > 0 {
			l.readCuts--
			data = data[:l.readCutAt]
		}
		_, _ = io.WriteString(w, data)
		return
	}
	if at := l.breakAt; at > 0 && l.cuts == 0 {
		l.breakAt = 0
		_, _ = io.WriteString(w, l.data[:at])
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	cut := l.cuts > 0
	if cut {
		l.cuts--
	}
	release := make(chan struct{})
	defer close(release)
	go func() {
		select {
		case <-r.Context().Done():
			k.mu.Lock()
			k.changed.Broadcast()
			k.mu.Unlock()
		case <-release:
		}
	}()
	for sent := 0; !stop(); {
		if sent < len(l.data) {
			_, _ = io.WriteString(w, l.data[sent:])
			w.(http.Flusher).Flush()
			sent = len(l.data)
			continue
		}
		if cut {
			if sent == 0 {
				w.WriteHeader(http.StatusBadRequest)
			}
			_, _ = io.WriteString(w, errorText)
			return
		}
		if l.closed {
			return
		}
		k.changed.Wait()
	}
}

// lastEntries returns the last n entries of the log's file, as a read with
// tailLines does: an entry holds a line, or at most logEntryBytes of one.
func lastEntries(data string, n int) string {
	var entries []string
	for _, line := range strings.SplitAfter(data, "\n") {
		for ; len(line) > logEntryBytes; line = line[logEntryBytes:] {
			entries = append(entries, line[:logEntryBytes])
		}
		if line != "" {
			entries = append(entries, line)
		}
	}
	return strings.Join(entries[max(0, len(entries)-n):], "")
}

// The adapter keeps the contract of the logs the worker's services follow,
// whatever the kubelet writes behind a log it cannot follow.
func TestTheAdapterKeepsTheLogFollowersContract(t *testing.T) {
	logfollowertest.RunContract(t, func(t *testing.T) logfollowertest.Logs { return newKubeletLogs(t) })
}

// The kubelet cannot follow the log of a container that has ended either: it
// serves the whole log and its error text, and only the log comes out.
func TestAFollowOfAnEndedContainerNeverHandsOverTheKubeletsErrorText(t *testing.T) {
	long := strings.Repeat("x", 3*logEntryBytes+100)
	for name, log := range map[string]string{
		"whole lines":                      "one\ntwo\n",
		"an end with no line break":        "one\ntwo",
		"a long line with no line break":   "one\n" + long,
		"only a line with no line break":   "one",
		"a long line that ends in a short": "one\n" + long + "\ntwo",
	} {
		t.Run(name, func(t *testing.T) {
			k := newKubeletLogs(t)
			k.Write("job-1-a", "dbt-job", log)
			k.Close("job-1-a", "dbt-job")
			k.CutFollows("job-1-a", "dbt-job", 1)
			stream, err := k.FollowLog(logfollowertest.Within(t), "job-1-a", "dbt-job")
			require.NoError(t, err)
			defer func() { _ = stream.Close() }()
			got, err := io.ReadAll(stream)
			require.ErrorIs(t, err, ports.ErrFollowCut)
			assert.True(t, strings.HasPrefix(log, string(got)), "only bytes of the log come out, in order")
			assert.GreaterOrEqual(t, len(got), strings.LastIndex(log, "\n")+1, "every whole line comes out")
		})
	}
}

// A line longer than what the adapter holds back comes out whole, once, when
// the container ended without a line break after it.
func TestAFollowHandsOverALongLineWithNoLineBreak(t *testing.T) {
	log := "one\n" + strings.Repeat("x", 3*logEntryBytes+100)
	k := newKubeletLogs(t)
	k.Write("job-1-a", "dbt-job", log)
	k.Close("job-1-a", "dbt-job")
	stream, err := k.FollowLog(logfollowertest.Within(t), "job-1-a", "dbt-job")
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	got, err := io.ReadAll(stream)
	require.NoError(t, err)
	assert.Equal(t, log, string(got))
}

// An answer that holds the kubelet's error text alone, with no byte of a log
// before it, hands over nothing.
func TestAFollowOfAnEmptyLogNeverHandsOverTheKubeletsErrorText(t *testing.T) {
	jobs := jobsOver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("follow") == "true" {
			_, _ = io.WriteString(w, errorText)
		}
	}))
	stream, err := jobs.FollowLog(logfollowertest.Within(t), "job-1-a", "dbt-job")
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	got, err := io.ReadAll(stream)
	require.ErrorIs(t, err, ports.ErrFollowCut)
	assert.Empty(t, got)
}

// A read of the log's end that breaks says nothing about the log: the follow
// ends cut, never as a whole one, though the break itself reads as io.EOF.
func TestAFollowWhoseEndCannotBeCheckedIsCut(t *testing.T) {
	jobs := jobsOver(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("follow") == "true" {
			_, _ = io.WriteString(w, "one\ntwo")
			return
		}
		conn, _, err := w.(http.Hijacker).Hijack()
		if assert.NoError(t, err) {
			_ = conn.Close()
		}
	}))
	stream, err := jobs.FollowLog(logfollowertest.Within(t), "job-1-a", "dbt-job")
	require.NoError(t, err)
	defer func() { _ = stream.Close() }()
	buf := make([]byte, 100)
	n, err := stream.Read(buf)
	require.NoError(t, err)
	assert.Equal(t, "one\n", string(buf[:n]))
	_, err = stream.Read(buf)
	require.ErrorIs(t, err, ports.ErrFollowCut)
	require.NotErrorIs(t, err, io.EOF)
}
