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
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/prometheus/client_golang/prometheus"
	clientmetrics "k8s.io/client-go/tools/metrics"
)

// Metrics hears the connector, the attempt owner, the file service and the
// worker's Kubernetes client, and exports what it hears.
type Metrics struct {
	open        prometheus.Gauge
	connections *prometheus.CounterVec
	intents     prometheus.Counter
	clockOffset prometheus.Gauge
	refusals    *prometheus.CounterVec
	// kubeWaits holds how long each request of the worker's Kubernetes
	// client waited at the client's rate limit, by verb.
	kubeWaits *prometheus.HistogramVec

	// reg registers clockOffset with the first offset the worker measures,
	// so no offset shows before there is one.
	reg       *pkgmetrics.Registry
	clockOnce sync.Once
}

var (
	_ ports.Observer = (*Metrics)(nil)
	_ ports.Refusals = (*Metrics)(nil)
)

// New registers continuo_worker_connection_open,
// continuo_worker_connections_total, continuo_worker_intents_taken_total,
// continuo_worker_refusals_total,
// continuo_worker_kubernetes_api_throttle_seconds and, once the worker
// measured one, continuo_worker_local_clock_offset_seconds on reg.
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
			Help: "The worker's clock minus execution-controller's database clock, as the worker last measured it; positive when the worker is ahead.",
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
	}
	for _, r := range ports.ConnectionResults() {
		m.connections.WithLabelValues(string(r))
	}
	for _, rule := range pkgmodel.WorkerRefusals() {
		m.refusals.WithLabelValues(string(rule))
	}
	reg.Register(m.open, m.connections, m.intents, m.refusals, m.kubeWaits)
	return m
}

// Refused counts one refusal for rule.
func (m *Metrics) Refused(rule pkgmodel.WorkerRefusal) {
	m.refusals.WithLabelValues(string(rule)).Inc()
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

// KubernetesClientWaits is client-go's rate limiter hook
// (clientmetrics.RegisterOpts.RateLimiterLatency), which client-go calls for
// every request a client with a rate limit sends: it records how long the
// request waited in continuo_worker_kubernetes_api_throttle_seconds under its
// verb. The request's URL holds the names of pods and Jobs, which name the
// tenant's projects and nodes and would make one series per pod, so no series
// carries it.
func (m *Metrics) KubernetesClientWaits() clientmetrics.LatencyMetric {
	return kubernetesClientWaits{waits: m.kubeWaits}
}

// RecordKubernetesClientWaits hands client-go KubernetesClientWaits, so every
// Kubernetes client of the process records its waits from then on. client-go
// takes the first registration of a process and ignores every later one, so
// call it once, before the first client sends a request.
func (m *Metrics) RecordKubernetesClientWaits() {
	clientmetrics.Register(clientmetrics.RegisterOpts{RateLimiterLatency: m.KubernetesClientWaits()})
}

// kubernetesClientWaits records each wait at the Kubernetes client's rate
// limit by verb (KubernetesClientWaits).
type kubernetesClientWaits struct{ waits *prometheus.HistogramVec }

func (k kubernetesClientWaits) Observe(_ context.Context, verb string, _ url.URL, wait time.Duration) {
	k.waits.WithLabelValues(verb).Observe(wait.Seconds())
}
