// Package metrics holds the worker's own Prometheus series, which a
// customer's own Prometheus can scrape without trusting execution-controller.
package metrics

import (
	"context"
	"net/url"
	"sync"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/prometheus/client_golang/prometheus"
	clientmetrics "k8s.io/client-go/tools/metrics"
)

// Metrics hears the connector, the attempt owner, the file service, the file
// folder check, the telemetry port's service and the worker's Kubernetes client,
// and exports what it hears.
type Metrics struct {
	open        prometheus.Gauge
	connections *prometheus.CounterVec
	intents     prometheus.Counter
	clockOffset prometheus.Gauge
	refusals    *prometheus.CounterVec
	// kubeWaits holds how long each request of the worker's Kubernetes
	// client waited at the client's rate limit, by verb.
	kubeWaits *prometheus.HistogramVec
	// folderBytes holds the bytes each part of the worker's file folder
	// takes on the disk, by part, and folderLimit the folder's limit, both as
	// last measured.
	folderBytes *prometheus.GaugeVec
	folderLimit prometheus.Gauge
	// telemetryTaken counts the requests the telemetry port took, by kind, and
	// telemetryRefused the ones it refused, by reason.
	telemetryTaken   *prometheus.CounterVec
	telemetryRefused *prometheus.CounterVec
	// spansSent counts the spans of node telemetry export that the tenant's address
	// took, and spansDropped the ones that never got there, by reason.
	spansSent    prometheus.Counter
	spansDropped *prometheus.CounterVec

	// reg registers clockOffset with the first offset the worker measures,
	// so no offset shows before there is one.
	reg        *pkgmetrics.Registry
	clockOnce  sync.Once
	folderOnce sync.Once
}

var (
	_ ports.Observer        = (*Metrics)(nil)
	_ ports.Refusals        = (*Metrics)(nil)
	_ ports.FolderGauges    = (*Metrics)(nil)
	_ ports.TelemetryCounts = (*Metrics)(nil)
	_ ports.SpanCounts      = (*Metrics)(nil)
)

// New registers continuo_worker_connection_open,
// continuo_worker_connections_total, continuo_worker_intents_taken_total,
// continuo_worker_refusals_total,
// continuo_worker_node_telemetry_requests_total,
// continuo_worker_node_telemetry_refusals_total,
// continuo_worker_node_telemetry_export_spans_sent_total,
// continuo_worker_node_telemetry_export_spans_dropped_total,
// continuo_worker_kubernetes_api_throttle_seconds, once the worker measured
// one, continuo_worker_local_clock_offset_seconds, and, once it measured its
// file folder, continuo_worker_file_folder_bytes and
// continuo_worker_file_folder_limit_bytes on reg.
func New(reg *pkgmetrics.Registry) *Metrics {
	m := &Metrics{reg: reg,
		open: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_worker_connection_open",
			Help: "1 while the worker holds a connection execution-controller welcomed, 0 otherwise.",
		}),
		connections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_worker_connections_total",
			Help: "Connections the worker made, by result: welcomed, refused (execution-controller answered a refusal), failed (not opened, or ended before Welcome) or inspected (a proxy opened the traffic, so the connection never opened).",
		}, []string{"result"}),
		intents: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuo_worker_intents_taken_total",
			Help: "Intents the worker took at a current epoch of its lease.",
		}),
		clockOffset: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_worker_local_clock_offset_seconds",
			Help: "The worker's clock minus execution-controller's database clock, by the surest of the worker's measurements; positive when the worker is ahead.",
		}),
		refusals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_worker_refusals_total",
			Help: "What the worker refused, by the worker_refusal word of the rule: each Run it created no Job for, and each input it refused because it does not match its stamp (stamp_mismatch, an optional input left out included).",
		}, []string{"rule"}),
		kubeWaits: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "continuo_worker_kubernetes_api_throttle_seconds",
			Help:    "How long each request of the worker's Kubernetes client waited at the client's own rate limit (WORKER_KUBE_CLIENT_QPS, WORKER_KUBE_CLIENT_BURST) before it was sent, by the request's HTTP verb.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"verb"}),
		folderBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "continuo_worker_file_folder_bytes",
			Help: "The bytes the files of each part of the worker's file folder (WORKER_FILE_DIR) take on the disk, by part: cache, buffers, outputs, logs, failed-logs, and other for any file outside them, as the worker last measured them.",
		}, []string{"part"}),
		folderLimit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_worker_file_folder_limit_bytes",
			Help: "The limit of the worker's file folder in bytes (WORKER_FILE_DIR_SIZE_LIMIT), past which Kubernetes evicts the worker.",
		}),
		telemetryTaken: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_worker_node_telemetry_requests_total",
			Help: "Requests with node telemetry the worker's telemetry port took from the pods of its Jobs, by kind: metrics (CPU and memory) or traces (the runtime and its queries).",
		}, []string{"kind"}),
		telemetryRefused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_worker_node_telemetry_refusals_total",
			Help: "Requests the worker's telemetry port refused, by reason.",
		}, []string{"reason"}),
		spansSent: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuo_worker_node_telemetry_export_spans_sent_total",
			Help: "Spans of node telemetry export that the tenant's address took.",
		}),
		spansDropped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_worker_node_telemetry_export_spans_dropped_total",
			Help: "Spans of node telemetry export that never got to the tenant's address, by reason: queue_full (the worker's queue had no room), refused (the address will not take them), gave_up (the address took them at no try) or stopping (the worker stopped first).",
		}, []string{"reason"}),
	}
	for _, r := range ports.ConnectionResults() {
		m.connections.WithLabelValues(string(r))
	}
	for _, rule := range pkgmodel.WorkerRefusals() {
		m.refusals.WithLabelValues(string(rule))
	}
	for _, kind := range telemetry.Kinds() {
		m.telemetryTaken.WithLabelValues(string(kind))
	}
	for _, reason := range telemetry.Reasons() {
		m.telemetryRefused.WithLabelValues(string(reason))
	}
	for _, why := range telemetryexport.Drops() {
		m.spansDropped.WithLabelValues(string(why))
	}
	reg.Register(m.open, m.connections, m.intents, m.refusals, m.kubeWaits, m.telemetryTaken, m.telemetryRefused, m.spansSent, m.spansDropped)
	return m
}

// Refused counts one refusal for rule.
func (m *Metrics) Refused(rule pkgmodel.WorkerRefusal) {
	m.refusals.WithLabelValues(string(rule)).Inc()
}

// TelemetryTaken counts one request of the kind the telemetry port took.
func (m *Metrics) TelemetryTaken(kind telemetry.Kind) {
	m.telemetryTaken.WithLabelValues(string(kind)).Inc()
}

// TelemetryRefused counts one request the telemetry port refused for reason.
func (m *Metrics) TelemetryRefused(reason telemetry.Reason) {
	m.telemetryRefused.WithLabelValues(string(reason)).Inc()
}

// SpansSent counts spans of node telemetry export that the tenant's address took.
func (m *Metrics) SpansSent(spans int) { m.spansSent.Add(float64(spans)) }

// SpansDropped counts spans of node telemetry export that never got there.
func (m *Metrics) SpansDropped(why telemetryexport.Drop, spans int) {
	m.spansDropped.WithLabelValues(string(why)).Add(float64(spans))
}

// Connection counts one connection that ended up with result.
func (m *Metrics) Connection(result ports.ConnectionResult) {
	m.connections.WithLabelValues(string(result)).Inc()
}

// ConnectionOpen sets whether a welcomed connection is open.
func (m *Metrics) ConnectionOpen(open bool) {
	if open {
		m.open.Set(1)
		return
	}
	m.open.Set(0)
}

// IntentTaken counts one intent taken.
func (m *Metrics) IntentTaken() { m.intents.Inc() }

// ClockOffset sets the measured clock offset; the series appears with the
// first one.
func (m *Metrics) ClockOffset(d time.Duration) {
	m.clockOffset.Set(d.Seconds())
	m.clockOnce.Do(func() { m.reg.Register(m.clockOffset) })
}

// kubeClientWaits is client-go's rate limiter hook
// (clientmetrics.RegisterOpts.RateLimiterLatency), which client-go calls for
// every request a client with a rate limit sends: it records how long the
// request waited in continuo_worker_kubernetes_api_throttle_seconds under its
// verb. client-go hands it the request's URL too, with every name and
// namespace replaced by {name} and {namespace}; the series leaves the URL out,
// so it holds one series per verb.
func (m *Metrics) kubeClientWaits() clientmetrics.LatencyMetric {
	return kubernetesClientWaits{waits: m.kubeWaits}
}

// RecordKubernetesClientWaits hands client-go kubeClientWaits, so every
// Kubernetes client of the process records its waits from then on. client-go
// takes the first registration of a process and ignores every later one, so
// call it once, before the first client sends a request.
func (m *Metrics) RecordKubernetesClientWaits() {
	clientmetrics.Register(clientmetrics.RegisterOpts{RateLimiterLatency: m.kubeClientWaits()})
}

// kubernetesClientWaits records each wait at the Kubernetes client's rate
// limit by verb (kubeClientWaits).
type kubernetesClientWaits struct{ waits *prometheus.HistogramVec }

func (k kubernetesClientWaits) Observe(_ context.Context, verb string, _ url.URL, wait time.Duration) {
	k.waits.WithLabelValues(verb).Observe(wait.Seconds())
}

// FileFolder implements ports.FolderGauges: it sets the bytes of every part
// of the file folder, 0 for a part the measure left out, and the folder's
// limit; the two series appear with the first measure.
func (m *Metrics) FileFolder(u filefolder.Use) {
	for _, p := range filefolder.Parts() {
		m.folderBytes.WithLabelValues(p).Set(float64(u.Bytes[p]))
	}
	m.folderLimit.Set(float64(u.Limit))
	m.folderOnce.Do(func() { m.reg.Register(m.folderBytes, m.folderLimit) })
}
