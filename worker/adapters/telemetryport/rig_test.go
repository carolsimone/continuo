package telemetryport_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/clusterkeys"
	"github.com/carolsimone/continuo/worker/adapters/k8sjobs"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/adapters/telemetryport"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/telemetrysends"
)

const (
	namespace = "analytics"
	issuer    = "https://kubernetes.default.svc.cluster.local"
	wait      = 5 * time.Second
)

// cluster stands in for the two pages of the Kubernetes API server that say
// who signs its tokens. token_integration_test.go reads them from a real API
// server.
type cluster struct {
	*httptest.Server

	mu sync.Mutex
	// keys are the keys the cluster signs with, by id, and published the ids
	// it names on its page.
	keys      map[string]*ecdsa.PrivateKey
	published []string
	// refuses is the status it answers both pages with, when not 0.
	refuses int
	// reads counts how often its keys were read.
	reads int
}

func newCluster(t testing.TB) *cluster {
	t.Helper()
	c := &cluster{keys: map[string]*ecdsa.PrivateKey{}}
	c.publish(t, "key-1")
	page := func(body func() any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.refuses != 0 {
				http.Error(w, "no", c.refuses)
				return
			}
			_ = json.NewEncoder(w).Encode(body())
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", page(func() any {
		return map[string]any{"issuer": issuer, "jwks_uri": "https://10.0.0.1:6443/openid/v1/jwks"}
	}))
	mux.HandleFunc("GET /openid/v1/jwks", page(func() any {
		c.reads++
		var set jose.JSONWebKeySet
		for _, id := range c.published {
			set.Keys = append(set.Keys, jose.JSONWebKey{KeyID: id, Key: &c.keys[id].PublicKey, Algorithm: "ES256", Use: "sig"})
		}
		return set
	}))
	c.Server = httptest.NewServer(mux)
	t.Cleanup(c.Close)
	return c
}

// addKey makes a key of the id, which the cluster does not publish.
func (c *cluster) addKey(t testing.TB, id string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.keys[id] = key
}

// publish makes the cluster publish the keys of ids alone, making the ones it
// has not got.
func (c *cluster) publish(t testing.TB, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if c.keys[id] == nil {
			c.addKey(t, id)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.published = ids
}

// refuse makes the cluster answer both pages with status, 0 for the pages.
func (c *cluster) refuse(status int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refuses = status
}

func (c *cluster) readCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}

// token is a pod token as Kubernetes mints it, signed with the key of the id
// key.
type token struct {
	key, issuer, audience string
	namespace, pod, uid   string
	issued, expires       time.Time
}

// tokenOf is the token of the pod of the name, whose UID is the name with
// "uid-" before it.
func tokenOf(pod string) token {
	now := time.Now()
	return token{key: "key-1", issuer: issuer, audience: "continuo-worker", namespace: namespace, pod: pod, uid: "uid-" + pod,
		issued: now, expires: now.Add(time.Hour)}
}

// sign is tok, signed. Like the helpers that send, it reports with assert, since
// tests call it in goroutines.
func (c *cluster) sign(t testing.TB, tok token) string {
	t.Helper()
	c.mu.Lock()
	key := c.keys[tok.key]
	c.mu.Unlock()
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: jose.JSONWebKey{Key: key, KeyID: tok.key}}, nil)
	if !assert.NoError(t, err) {
		return ""
	}
	kubernetes := map[string]any{"namespace": tok.namespace, "serviceaccount": map[string]string{"name": "continuo-job", "uid": "sa-1"}}
	if tok.pod != "" {
		kubernetes["pod"] = map[string]string{"name": tok.pod, "uid": tok.uid}
	}
	signed, err := jwt.Signed(signer).Claims(map[string]any{
		"iss": tok.issuer, "aud": []string{tok.audience}, "sub": "system:serviceaccount:" + tok.namespace + ":continuo-job",
		"iat": tok.issued.Unix(), "nbf": tok.issued.Unix(), "exp": tok.expires.Unix(), "kubernetes.io": kubernetes,
	}).Serialize()
	assert.NoError(t, err)
	return signed
}

// rig is a worker's telemetry port over a fake cluster, with the attempts the
// worker follows: the Job job-1 of attempt a-1 with its running pod job-1-x.
type rig struct {
	cluster *cluster
	kube    *fake.Clientset
	service *telemetrysends.Service
	owner   *attempts.Owner
	port    ports.NodeTelemetry
	metrics *pkgmetrics.Registry
	logs    *logs
	url     string
}

func newRig(t testing.TB, cfg telemetrysends.Config) *rig {
	t.Helper()
	return newRigOf(t, newCluster(t), cfg)
}

func newRigOf(t testing.TB, c *cluster, cfg telemetrysends.Config) *rig {
	t.Helper()
	r := &rig{cluster: c, kube: fake.NewClientset(), metrics: pkgmetrics.New("worker"), logs: &logs{}}
	r.addJob(t, "job-1", "a-1", corev1.PodRunning)
	api, err := kubernetes.NewForConfig(&rest.Config{Host: c.URL})
	require.NoError(t, err)
	r.serve(t, cfg, api, r.jobs())
	r.follow(t)
	return r
}

// jobs is the worker's view of the fake cluster's Jobs.
func (r *rig) jobs() *k8sjobs.Jobs {
	return k8sjobs.New(r.kube, k8sjobs.Settings{Namespace: namespace, WorkerID: "w1"})
}

// serve gives r the telemetry port of the worker of jobs, which reads the keys
// that sign the pod tokens from api. The worker's clock is 3 seconds ahead of
// continuo's server time.
func (r *rig) serve(t testing.TB, cfg telemetrysends.Config, api kubernetes.Interface, jobs *k8sjobs.Jobs) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, jobs.Watch(ctx))
	logger := slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	r.service = telemetrysends.New(cfg, clusterkeys.New(api), jobs, workermetrics.New(r.metrics), logger)
	var gauge clock.Gauge
	now := time.Now()
	gauge.Note(clock.Exchange{WorkerSent: now.Add(3 * time.Second), ServerReceived: now, ServerSent: now, WorkerReceived: now.Add(3 * time.Second)})
	r.owner = attempts.New(attempts.Config{}, jobs, logger, attempts.WithClock(&gauge))
	r.port = r.service.Into(r.owner)
	ended := make(chan struct{})
	go func() { defer close(ended); r.service.Run(ctx) }()
	server := httptest.NewServer(telemetryport.Handler(r.port, logger))
	r.url = server.URL
	t.Cleanup(func() { server.Close(); cancel(); within(t, ended, "the service never ended") })
}

// follow makes the worker follow every Job of the cluster that has no exit
// record, as it does when it starts.
func (r *rig) follow(t testing.TB) {
	t.Helper()
	require.NoError(t, r.owner.Restore(context.Background()))
}

// within waits for a value of ch, or its end, at most wait long.
func within[T any](t testing.TB, ch <-chan T, otherwise string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(wait):
		t.Fatal(otherwise)
		panic("unreachable")
	}
}

// addPod is addJob with a worker that follows the attempt.
func (r *rig) addPod(t testing.TB, job, attempt string, phase corev1.PodPhase) {
	t.Helper()
	r.addJob(t, job, attempt, phase)
	r.follow(t)
}

// addJob gives the cluster the Job of the name for attempt, with its pod,
// which is named as the Job with "-x" behind it.
func (r *rig) addJob(t testing.TB, job, attempt string, phase corev1.PodPhase) {
	t.Helper()
	_, err := r.kube.BatchV1().Jobs(namespace).Create(context.Background(), &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: job, UID: types.UID("uid-" + job),
		CreationTimestamp: metav1.Now(), Labels: map[string]string{recipe.WorkerLabel: "w1"}, Annotations: map[string]string{"continuo-worker/attempt": attempt,
			"continuo-worker/start-timeout-seconds": "900", "continuo-worker/deadline-seconds": "4500"}}}, metav1.CreateOptions{})
	require.NoError(t, err)
	r.addPodAlone(t, job+"-x", job, phase, jobAsController(job, "uid-"+job))
}

// addPodAlone gives the cluster the pod of the name with the label of the Job
// job and the owners given, and no Job.
func (r *rig) addPodAlone(t testing.TB, name, job string, phase corev1.PodPhase, owners ...metav1.OwnerReference) {
	t.Helper()
	_, err := r.kube.CoreV1().Pods(namespace).Create(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name),
		CreationTimestamp: metav1.Now(), OwnerReferences: owners,
		Labels: map[string]string{recipe.WorkerLabel: "w1", "job-name": job}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status: corev1.PodStatus{Phase: phase, ContainerStatuses: []corev1.ContainerStatus{{Name: "main", State: stateIn(phase)}}}}, metav1.CreateOptions{})
	require.NoError(t, err)
}

// stateIn is the state of the main container of a pod in phase.
func stateIn(phase corev1.PodPhase) corev1.ContainerState {
	now := metav1.NewTime(time.Now().UTC().Truncate(time.Second)) // as Kubernetes gives it
	ended := &corev1.ContainerStateTerminated{StartedAt: now, FinishedAt: now}
	switch phase {
	case corev1.PodSucceeded:
	case corev1.PodFailed:
		ended.ExitCode = 1
	default:
		return corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}}
	}
	return corev1.ContainerState{Terminated: ended}
}

// jobAsController is what Kubernetes writes on each pod of the Job of the name
// and UID.
func jobAsController(name, uid string) metav1.OwnerReference {
	return *metav1.NewControllerRef(&metav1.ObjectMeta{Name: name, UID: types.UID(uid)}, batchv1.SchemeGroupVersion.WithKind("Job"))
}

// answer is what the port answered.
type answer struct {
	status             int
	body               string
	received, answered time.Time
}

// send posts body to path with authorization and returns the answer, whose
// two times lie between the moments before and after the request.
func (r *rig) send(t testing.TB, path, authorization string, body []byte) answer {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, r.url+path, bytes.NewReader(body))
	if !assert.NoError(t, err) {
		return answer{}
	}
	request.Header.Set("Content-Type", nodetelemetry.PortContentType)
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}
	return r.do(t, request)
}

func (r *rig) do(t testing.TB, request *http.Request) answer {
	t.Helper()
	before := time.Now()
	response, err := http.DefaultClient.Do(request)
	if !assert.NoError(t, err) {
		return answer{}
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	assert.NoError(t, err)
	a := answer{status: response.StatusCode, body: string(body),
		received: timeOf(t, response, nodetelemetry.PortReceivedAtHeader), answered: timeOf(t, response, nodetelemetry.PortAnsweredAtHeader)}
	assert.False(t, a.received.Before(before), "received before it was sent")
	assert.False(t, a.answered.Before(a.received), "answered before it was received")
	assert.False(t, a.answered.After(time.Now()), "answered after the answer came")
	return a
}

// timeOf is the time the header of the name gives, in nanoseconds.
func timeOf(t testing.TB, response *http.Response, name string) time.Time {
	t.Helper()
	nanos, err := strconv.ParseInt(response.Header.Get(name), 10, 64)
	assert.NoError(t, err, "%s: %q", name, response.Header.Get(name))
	return time.Unix(0, nanos)
}

// takes sends the pod's metrics until the port takes them, as mask's telemetry
// process does.
func (r *rig) takes(t testing.TB, pod string) {
	t.Helper()
	bearer := "Bearer " + r.cluster.sign(t, tokenOf(pod))
	require.Eventually(t, func() bool {
		return r.send(t, nodetelemetry.PortMetricsPath, bearer, usage(t)).status == http.StatusOK
	}, wait, 10*time.Millisecond)
}

// count is the value of the series the worker's metrics page shows.
func (r *rig) count(t testing.TB, series string) int {
	t.Helper()
	page := httptest.NewRecorder()
	r.metrics.Handler().ServeHTTP(page, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for line := range strings.Lines(page.Body.String()) {
		if value, ok := strings.CutPrefix(line, series+" "); ok {
			n, err := strconv.Atoi(strings.TrimSpace(value))
			require.NoError(t, err)
			return n
		}
	}
	t.Fatalf("the metrics page has no series %s", series)
	return 0
}

func (r *rig) taken(t testing.TB, kind string) int {
	t.Helper()
	return r.count(t, `continuo_worker_node_telemetry_requests_total{component="worker",kind="`+kind+`"}`)
}

func (r *rig) refused(t testing.TB, reason string) int {
	t.Helper()
	return r.count(t, `continuo_worker_node_telemetry_refusals_total{component="worker",reason="`+reason+`"}`)
}

// usage is a metrics request with one number.
func usage(t testing.TB) []byte {
	t.Helper()
	body, err := proto.Marshal(&metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{
		Metrics: []*metricspb.Metric{{Name: nodetelemetry.MetricMemoryPeak, Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
			DataPoints: []*metricspb.NumberDataPoint{{TimeUnixNano: 1, Value: &metricspb.NumberDataPoint_AsInt{AsInt: 1 << 20}}}}}}}}}}}})
	assert.NoError(t, err)
	return body
}

// logs keeps the lines the worker logs.
type logs struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.text.String()
}
