package k8sjobs_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// logServer plays the API server's pod log endpoint, since the real API
// server of the integration tests has no kubelet to serve a log: it lists the
// one pod of the Job job-1, and serves the log of its container as a stream
// of size bytes, its first piece at once and the rest once more is closed, so
// a test sees what reached the reader before the server sent it all.
type logServer struct {
	size  int
	first int
	more  chan struct{}
	// follow is what the last log request asked for: whether to follow the
	// log, and which container.
	follow    chan string
	container chan string
}

func (s *logServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/v1/namespaces/continuo-jobs/pods":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(corev1.PodList{TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"},
			Items: []corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Name: "job-1-x", Namespace: "continuo-jobs"}}}})
	case "/api/v1/namespaces/continuo-jobs/pods/job-1-x/log":
		s.follow <- r.URL.Query().Get("follow")
		s.container <- r.URL.Query().Get("container")
		w.Header().Set("Content-Type", "text/plain")
		line := bytes.Repeat([]byte("x"), 1023)
		line = append(line, '\n')
		write := func(n int) {
			for ; n > 0; n -= len(line) {
				_, _ = w.Write(line[:min(n, len(line))])
			}
			w.(http.Flusher).Flush()
		}
		write(s.first)
		select {
		case <-s.more:
		case <-r.Context().Done():
			return
		}
		write(s.size - s.first)
	default:
		http.NotFound(w, r)
	}
}

// newLogServer starts a logServer of a 20 MiB log whose first 32 KiB come at
// once, and an adapter over a real client of it.
func newLogServer(t *testing.T) (*logServer, *k8sjobs.Jobs) {
	t.Helper()
	s := &logServer{size: 20 << 20, first: 32 << 10, more: make(chan struct{}), follow: make(chan string, 1), container: make(chan string, 1)}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL})
	require.NoError(t, err)
	return s, k8sjobs.New(cs, goldenSettings(t))
}

// readAtLeast reads n bytes of r within a few seconds.
func readAtLeast(t *testing.T, r io.Reader, n int) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(r, make([]byte, n))
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatalf("the first %d bytes of the log did not arrive before the rest was sent", n)
	}
}

// within receives from c within a few seconds.
func within[T any](t *testing.T, c <-chan T) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(5 * time.Second):
		require.FailNow(t, "nothing arrived")
		var zero T
		return zero
	}
}

// ReadLog and FollowLog hand over a 20 MiB log as it arrives: its first bytes
// are read before the server has sent the rest, and the rest follows, so the
// adapter never holds a whole log.
func TestTheLogsAreHandedOverAsTheyArrive(t *testing.T) {
	for name, open := range map[string]func(*k8sjobs.Jobs) (io.ReadCloser, error){
		"ReadLog": func(j *k8sjobs.Jobs) (io.ReadCloser, error) {
			return j.ReadLog(context.Background(), "job-1", "stage-in")
		},
		"FollowLog": func(j *k8sjobs.Jobs) (io.ReadCloser, error) {
			return j.FollowLog(context.Background(), "job-1-x", "stage-in")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, jobs := newLogServer(t)
			opened := make(chan io.ReadCloser, 1)
			go func() {
				log, err := open(jobs)
				assert.NoError(t, err)
				opened <- log
			}()
			var log io.ReadCloser
			select {
			case log = <-opened:
			case <-time.After(5 * time.Second):
				t.Fatal("the log opens only once the server sent all of it")
			}
			require.NotNil(t, log)
			defer func() { _ = log.Close() }()
			assert.Equal(t, "stage-in", within(t, s.container))
			assert.Equal(t, map[string]string{"ReadLog": "", "FollowLog": "true"}[name], within(t, s.follow))

			readAtLeast(t, log, s.first)
			close(s.more)
			copied := make(chan int64, 1)
			go func() {
				rest, err := io.Copy(io.Discard, log)
				assert.NoError(t, err)
				copied <- rest
			}()
			assert.Equal(t, int64(s.size-s.first), within(t, copied))
		})
	}
}
