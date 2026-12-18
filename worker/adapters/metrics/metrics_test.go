package metrics

import (
	"context"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/service/ports"
)

func scrape(reg *pkgmetrics.Registry) string {
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

// The worker's own series: whether a connection is open, how each connection
// went (every result exported from the start), the intents it took and the
// clock offset it measured.
func TestMetrics_ExportTheWorkersOwnSeries(t *testing.T) {
	reg := pkgmetrics.New("worker")
	m := New(reg)

	body := scrape(reg)
	for _, want := range []string{
		`continuo_worker_connection_open{component="worker"} 0`,
		`continuo_worker_connections_total{component="worker",result="welcomed"} 0`,
		`continuo_worker_connections_total{component="worker",result="refused"} 0`,
		`continuo_worker_connections_total{component="worker",result="failed"} 0`,
		`continuo_worker_connections_total{component="worker",result="inspected"} 0`,
		`continuo_worker_intents_taken_total{component="worker"} 0`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("before any connection: missing %q", want)
		}
	}
	if strings.Contains(body, "continuo_worker_local_clock_offset_seconds{") {
		t.Error("a clock offset is exported before the worker measured one")
	}

	m.Connection(ports.ConnectionFailed)
	m.Connection(ports.ConnectionInspected)
	m.Connection(ports.ConnectionWelcomed)
	m.ConnectionOpen(true)
	m.IntentTaken()
	m.IntentTaken()
	m.ClockOffset(-1500 * time.Millisecond)

	body = scrape(reg)
	for _, want := range []string{
		`continuo_worker_connection_open{component="worker"} 1`,
		`continuo_worker_connections_total{component="worker",result="welcomed"} 1`,
		`continuo_worker_connections_total{component="worker",result="failed"} 1`,
		`continuo_worker_connections_total{component="worker",result="inspected"} 1`,
		`continuo_worker_intents_taken_total{component="worker"} 2`,
		`continuo_worker_local_clock_offset_seconds{component="worker"} -1.5`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing %q", want)
		}
	}

	m.ConnectionOpen(false)
	if !strings.Contains(scrape(reg), `continuo_worker_connection_open{component="worker"} 0`+"\n") {
		t.Error("a closed connection still shows open")
	}
}

// Every refusal of the worker is counted by the worker_refusal word of its
// rule, each word exported at 0 from the start, so the company's own
// Prometheus can alert on one without trusting execution-controller.
func TestMetrics_CountRefusalsByRule(t *testing.T) {
	reg := pkgmetrics.New("worker")
	m := New(reg)
	body := scrape(reg)
	for _, rule := range pkgmodel.WorkerRefusals() {
		want := `continuo_worker_refusals_total{component="worker",rule="` + string(rule) + `"} 0`
		if !strings.Contains(body, want+"\n") {
			t.Errorf("before any refusal: missing %q", want)
		}
	}
	m.Refused(pkgmodel.WorkerRefusalStampMismatch)
	m.Refused(pkgmodel.WorkerRefusalStampMismatch)
	m.Refused(pkgmodel.WorkerRefusalFolderRefused)
	body = scrape(reg)
	for _, want := range []string{
		`continuo_worker_refusals_total{component="worker",rule="stamp_mismatch"} 2`,
		`continuo_worker_refusals_total{component="worker",rule="folder_refused"} 1`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing %q", want)
		}
	}
}

// Each wait of the worker's Kubernetes client at its rate limit is recorded in
// continuo_worker_kubernetes_api_throttle_seconds under the request's verb,
// with a bucket at 50 ms. The URL client-go hands the hook, its names and
// namespaces replaced by {name} and {namespace}, is on no series.
func TestMetrics_RecordEachKubernetesClientWaitByVerb(t *testing.T) {
	reg := pkgmetrics.New("worker")
	m := New(reg)
	waits := m.kubeClientWaits()
	podLog, _ := url.Parse("https://10.96.0.1/api/v1/namespaces/%7Bnamespace%7D/pods/%7Bname%7D/log?container=%7Bvalue%7D&follow=%7Bvalue%7D")
	job, _ := url.Parse("https://10.96.0.1/apis/batch/v1/namespaces/%7Bnamespace%7D/jobs/%7Bname%7D")

	waits.Observe(context.Background(), "GET", *podLog, 1200*time.Millisecond)
	waits.Observe(context.Background(), "GET", *podLog, 0)
	waits.Observe(context.Background(), "PATCH", *job, 30*time.Millisecond)

	body := scrape(reg)
	for _, want := range []string{
		`continuo_worker_kubernetes_api_throttle_seconds_bucket{component="worker",verb="GET",le="0.05"} 1`,
		`continuo_worker_kubernetes_api_throttle_seconds_count{component="worker",verb="GET"} 2`,
		`continuo_worker_kubernetes_api_throttle_seconds_bucket{component="worker",verb="PATCH",le="0.05"} 1`,
		`continuo_worker_kubernetes_api_throttle_seconds_count{component="worker",verb="PATCH"} 1`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing %q", want)
		}
	}
	for _, leak := range []string{"10.96.0.1", "/api", "{name}", "%7Bname%7D", "url="} {
		if strings.Contains(body, leak) {
			t.Errorf("a series carries %q from the request's URL", leak)
		}
	}
}
