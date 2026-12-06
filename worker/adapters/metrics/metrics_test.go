package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
	m.Problem("a proxy inspects traffic to execution-controller:50057; add it to the inspection exclusion list")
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
