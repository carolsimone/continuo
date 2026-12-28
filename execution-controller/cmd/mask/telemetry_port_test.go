package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/pkg/recipe"
)

// telemetryPort plays the worker's telemetry port, by the contract in
// pkg/nodetelemetry/spans.yaml ("the telemetry port"). It keeps every request
// it gets. The real port cannot run in a test of this component, because it is
// the worker's (worker/adapters/telemetryport), whose tests read a recorded last
// send of mask.
type telemetryPort struct {
	t      testing.TB
	url    string
	server *httptest.Server
	// closedFor is how long the port takes no connection at first, as the port
	// of a worker that restarts does.
	closedFor time.Duration
	// ahead is how far the port's clock is ahead of this machine's.
	ahead time.Duration
	// onTheWay is how long request number n, counted from 1, is on its way
	// before it reaches the port. Nil is no time.
	onTheWay func(n int) time.Duration
	// status is the status the port answers r with, once it returns. Nil
	// answers 200 to every request. It runs in a goroutine of the server.
	status func(r *sent) int

	mu       sync.Mutex
	numbers  int
	requests []*sent
}

// sent is one request the port got.
type sent struct {
	// number counts the requests of the port from 1.
	number        int
	method, path  string
	authorization string
	contentType   string
	at            time.Time
	// metrics is what a request to the metrics path holds, and spans what one
	// to the traces path holds.
	metrics *metricspb.MetricsData
	spans   *tracepb.TracesData
	// gone is closed when the sender has given the request up.
	gone <-chan struct{}
}

// newTelemetryPort starts a port, which change can alter before its first
// request.
func newTelemetryPort(t testing.TB, change ...func(*telemetryPort)) *telemetryPort {
	t.Helper()
	port := &telemetryPort{t: t}
	for _, c := range change {
		c(port)
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(port.serve))
	port.server = server
	t.Cleanup(server.Close)
	if port.closedFor == 0 {
		server.Start()
		port.url = server.URL
		return port
	}
	closed := newClosedPort(t)
	port.url = closed.url
	opening := time.AfterFunc(port.closedFor, func() {
		listener, err := closed.listen(128)
		if !assert.NoError(t, err) {
			return
		}
		_ = server.Listener.Close()
		server.Listener = listener
		server.Start()
	})
	t.Cleanup(func() { opening.Stop() })
	return port
}

func (port *telemetryPort) serve(w http.ResponseWriter, r *http.Request) {
	port.mu.Lock()
	port.numbers++
	n := port.numbers
	port.mu.Unlock()
	if port.onTheWay != nil {
		time.Sleep(port.onTheWay(n))
	}
	received := time.Now().Add(port.ahead)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, nodetelemetry.PortBodyLimit))
	if err != nil {
		return // The sender gave the request up while it wrote it.
	}
	s := &sent{number: n, method: r.Method, path: r.URL.Path, authorization: r.Header.Get("Authorization"), contentType: r.Header.Get("Content-Type"), at: time.Now(), gone: r.Context().Done()}
	switch s.path {
	case nodetelemetry.PortMetricsPath:
		s.metrics = &metricspb.MetricsData{}
		err = proto.Unmarshal(body, s.metrics)
	case nodetelemetry.PortTracesPath:
		s.spans = &tracepb.TracesData{}
		err = proto.Unmarshal(body, s.spans)
	}
	if err != nil {
		port.t.Errorf("the body of a request to %s is no OTLP: %v", s.path, err)
	}
	port.mu.Lock()
	port.requests = append(port.requests, s)
	port.mu.Unlock()

	status := http.StatusOK
	if port.status != nil {
		status = port.status(s)
	}
	w.Header().Set(nodetelemetry.PortReceivedAtHeader, strconv.FormatInt(received.UnixNano(), 10))
	w.Header().Set(nodetelemetry.PortAnsweredAtHeader, strconv.FormatInt(time.Now().Add(port.ahead).UnixNano(), 10))
	w.WriteHeader(status)
}

// closeConnections closes every connection to the port, as a worker that ends does.
// The port takes new ones at once.
func (port *telemetryPort) closeConnections() { port.server.CloseClientConnections() }

// env asks mask for its telemetry process, which sends to the port.
func (port *telemetryPort) env() string { return recipe.TelemetryURLEnv + "=" + port.url }

// all returns the requests the port got so far.
func (port *telemetryPort) all() []*sent {
	port.mu.Lock()
	defer port.mu.Unlock()
	return slices.Clone(port.requests)
}

// to returns the requests to path the port got so far.
func (port *telemetryPort) to(path string) []*sent {
	return slices.DeleteFunc(port.all(), func(s *sent) bool { return s.path != path })
}

// waitFor waits until the port got n requests to path, and returns the last
// of them.
func (port *telemetryPort) waitFor(n int, path string) *sent {
	port.t.Helper()
	require.Eventually(port.t, func() bool { return len(port.to(path)) >= n }, 10*time.Second, 5*time.Millisecond,
		"the port never got request %d to %s", n, path)
	return port.to(path)[n-1]
}

// first waits for the first request to the traces path that has what has looks
// for, and returns it.
func (port *telemetryPort) first(has func(s *sent) bool) *sent {
	port.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, s := range port.to(nodetelemetry.PortTracesPath) {
			if has(s) {
				return s
			}
		}
	}
	require.FailNow(port.t, "the port never got the request")
	return nil
}

// lastSends are the requests to the traces path of the last send, more than
// one when it was made again. A request that was given up when the command
// ended can reach the port after them.
func (port *telemetryPort) lastSends() []*sent {
	port.t.Helper()
	return slices.DeleteFunc(port.to(nodetelemetry.PortTracesPath), func(s *sent) bool { return !s.isLast(port.t) })
}

// metric is the metric name of a request to the metrics path.
func (s *sent) metric(t testing.TB, name string) *metricspb.Metric {
	t.Helper()
	require.Len(t, s.metrics.GetResourceMetrics(), 1)
	require.Len(t, s.metrics.GetResourceMetrics()[0].GetScopeMetrics(), 1)
	metrics := s.metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
	require.Len(t, metrics, 3)
	for _, m := range metrics {
		if m.GetName() == name {
			return m
		}
	}
	require.FailNow(t, "a metrics request without "+name)
	return nil
}

// workingSet, peak and cpuTime are the numbers of a request to the metrics
// path.
func (s *sent) workingSet(t testing.TB) int64 {
	t.Helper()
	return s.metric(t, nodetelemetry.MetricContainerMemoryWorkingSet).GetSum().GetDataPoints()[0].GetAsInt()
}

func (s *sent) peak(t testing.TB) int64 {
	t.Helper()
	return s.metric(t, nodetelemetry.MetricMemoryPeak).GetGauge().GetDataPoints()[0].GetAsInt()
}

func (s *sent) cpuTime(t testing.TB) float64 {
	t.Helper()
	return s.metric(t, nodetelemetry.MetricContainerCPUTime).GetSum().GetDataPoints()[0].GetAsDouble()
}

// readAfter is how long after mask started the numbers of a request to the
// metrics path were read.
func (s *sent) readAfter(t testing.TB) time.Duration {
	t.Helper()
	point := s.metric(t, nodetelemetry.MetricMemoryPeak).GetGauge().GetDataPoints()[0]
	return time.Duration(point.GetTimeUnixNano() - point.GetStartTimeUnixNano()) //nolint:gosec // G115: no attempt of a test lasts longer than a minute
}

// allSpans are the spans of a request to the traces path: the one that is
// under no other, and the ones under it.
func (s *sent) allSpans(t testing.TB) (runtime *tracepb.Span, queries []*tracepb.Span) {
	t.Helper()
	if !assert.Len(t, s.spans.GetResourceSpans(), 1) || !assert.Len(t, s.spans.GetResourceSpans()[0].GetScopeSpans(), 1) {
		return nil, nil
	}
	for _, span := range s.spans.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans() {
		if len(span.GetParentSpanId()) != 0 {
			queries = append(queries, span)
			continue
		}
		assert.Nil(t, runtime, "a send has one runtime span")
		runtime = span
	}
	assert.NotNil(t, runtime, "every send has the runtime span")
	return runtime, queries
}

// runtimeSpan is the runtime span of a request to the traces path.
func (s *sent) runtimeSpan(t testing.TB) *tracepb.Span {
	t.Helper()
	runtime, _ := s.allSpans(t)
	return runtime
}

// length is how long the runtime span of a request lasts.
func (s *sent) length(t testing.TB) time.Duration {
	t.Helper()
	span := s.runtimeSpan(t)
	return time.Duration(span.GetEndTimeUnixNano() - span.GetStartTimeUnixNano()) //nolint:gosec // G115: no span of a test lasts longer than a minute
}

// attribute is the value of the attribute name of a request's runtime span,
// and nil when it has none.
func (s *sent) attribute(t testing.TB, name string) *commonpb.AnyValue {
	t.Helper()
	return valueOf(s.runtimeSpan(t).GetAttributes(), name)
}

// clockOffset is how far the worker's clock is ahead, as a request to the traces
// path says.
func (s *sent) clockOffset(t testing.TB) time.Duration {
	t.Helper()
	value := s.attribute(t, nodetelemetry.AttrMachineClockOffset)
	require.NotNil(t, value, "the send has no clock offset")
	return inSeconds(value)
}

// valueOf is the value of the attribute name, and nil when there is none.
func valueOf(attributes []*commonpb.KeyValue, name string) *commonpb.AnyValue {
	for _, a := range attributes {
		if a.GetKey() == name {
			return a.GetValue()
		}
	}
	return nil
}

// isLast reports whether a request to the traces path is of the last send.
func (s *sent) isLast(t testing.TB) bool {
	t.Helper()
	value := s.attribute(t, nodetelemetry.AttrLastSend)
	assert.NotNil(t, value, "every send says whether it is the last")
	return value.GetBoolValue()
}

// hasWholeList reports whether a request to the traces path says that its queries
// are those of the whole attempt so far.
func (s *sent) hasWholeList(t testing.TB) bool {
	t.Helper()
	return s.attribute(t, nodetelemetry.AttrWholeQueryList).GetBoolValue()
}

// hang leaves a request without an answer until the sender gives it up, and for
// 10 seconds at most.
func (s *sent) hang() {
	select {
	case <-s.gone:
	case <-time.After(10 * time.Second):
	}
}
