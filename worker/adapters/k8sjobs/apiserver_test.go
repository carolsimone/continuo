//go:build integration

package k8sjobs_test

import (
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/carolsimone/continuo/worker/adapters/internal/apiservertest"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes"
)

// The adapter's tests run against a real Kubernetes API server
// (apiservertest), as the worker's ServiceAccount bound to the Role the chart
// gives the worker, so a call that Role does not allow fails here as it would
// in a cluster.

// TestMain stops the API server once the package's tests end.
func TestMain(m *testing.M) { os.Exit(runTests(m)) }

func runTests(m *testing.M) int {
	defer apiservertest.Stop()
	return m.Run()
}

// workerFixture is the adapter of one test and what the test reads it with.
type workerFixture struct {
	// jobs is the adapter, running as the worker's ServiceAccount under the
	// chart's Role, with the worker's default rate limit, as the worker's own
	// client runs.
	jobs *k8sjobs.Jobs
	// admin is a client as a user in system:masters.
	admin kubernetes.Interface
	// settings are the adapter's settings; their namespace is the test's own.
	settings k8sjobs.Settings
	// requests counts every request the adapter sends the API server.
	requests *requestLog
}

// newWorkerFixture returns the fixture of a test: the adapter in a namespace of the
// test's own, which also holds the ServiceAccount the Jobs' pods run under.
func newWorkerFixture(t testing.TB) workerFixture {
	t.Helper()
	settings := k8sjobs.Settings{Namespace: apiservertest.Namespace("worker"), WorkerID: "worker",
		JobServiceAccount: "continuo-job", JobTTL: 30 * time.Minute, Steps: goldenSettings(t).Steps, ScratchSizeLimitBytes: 10 << 30,
		Sizes: goldenSizes(),
		Rules: rules.Rules{SecretRoles: goldenSecretRoles}, MaskPatterns: []string{`tok-[0-9a-f]{32}`}}
	requests := &requestLog{}
	cfg := apiservertest.WorkerConfig(t, settings.Namespace, nil, []string{settings.JobServiceAccount}, requests.recording)
	worker, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	return workerFixture{jobs: k8sjobs.New(worker, settings), admin: apiservertest.Admin(t), settings: settings, requests: requests}
}

// requestLog counts the requests a client sends the API server, by verb and
// resource, as Kubernetes' audit log names them: "get jobs", "list pods",
// "watch pods", "patch jobs", "get pods/log".
type requestLog struct {
	mu     sync.Mutex
	counts map[string]int
	// sent are the paths of the requests, in the order they were sent.
	sent []string
}

func (r *requestLog) recording(next http.RoundTripper) http.RoundTripper {
	return apiservertest.RoundTripper(func(req *http.Request) (*http.Response, error) {
		r.mu.Lock()
		if r.counts == nil {
			r.counts = map[string]int{}
		}
		r.counts[requestOf(req)]++
		r.sent = append(r.sent, req.URL.Path)
		r.mu.Unlock()
		return next.RoundTrip(req)
	})
}

// counted returns the requests counted since the last reset.
func (r *requestLog) counted() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.counts)
}

// total returns how many requests were counted since the last reset.
func (r *requestLog) total() int {
	n := 0
	for _, c := range r.counted() {
		n += c
	}
	return n
}

// paths returns the paths of the requests sent since the last reset, in
// order.
func (r *requestLog) paths() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.sent)
}

func (r *requestLog) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counts, r.sent = map[string]int{}, nil
}

// requestOf names a request by its verb and resource: the path is
// /api/v1/namespaces/<namespace>/<resource>[/<name>[/<subresource>]], or
// /apis/<group>/<version>/namespaces/... for a resource of a group.
func requestOf(req *http.Request) string {
	segments := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
	at := slices.Index(segments, "namespaces")
	if at < 0 || at+2 >= len(segments) {
		return req.Method + " " + req.URL.Path
	}
	rest := segments[at+2:]
	resource, named := rest[0], len(rest) > 1
	if len(rest) > 2 {
		resource += "/" + rest[2]
	}
	verb := map[string]string{http.MethodPost: "create", http.MethodPut: "update", http.MethodPatch: "patch",
		http.MethodDelete: "delete"}[req.Method]
	switch {
	case req.Method == http.MethodGet && req.URL.Query().Get("watch") == "true":
		verb = "watch"
	case req.Method == http.MethodGet && named:
		verb = "get"
	case req.Method == http.MethodGet:
		verb = "list"
	}
	return verb + " " + resource
}
