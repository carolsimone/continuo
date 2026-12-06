// Package metrics holds the worker's own Prometheus series, which a
// customer's own Prometheus can scrape without trusting execution-controller.
package metrics

import (
	"sync"
	"time"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics hears the connector and exports what it hears.
type Metrics struct {
	open        prometheus.Gauge
	connections *prometheus.CounterVec
	intents     prometheus.Counter
	clockOffset prometheus.Gauge

	// reg registers clockOffset with the first offset the worker measures,
	// so no offset shows before there is one.
	reg       *pkgmetrics.Registry
	clockOnce sync.Once
}

var _ ports.Observer = (*Metrics)(nil)

// New registers continuo_worker_connection_open,
// continuo_worker_connections_total, continuo_worker_intents_taken_total and,
// once the worker measured one, continuo_worker_local_clock_offset_seconds on
// reg.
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
	}
	for _, r := range ports.ConnectionResults() {
		m.connections.WithLabelValues(string(r))
	}
	reg.Register(m.open, m.connections, m.intents)
	return m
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

// Problem is no metric: the result inspected counts what it reports.
func (m *Metrics) Problem(string) {}

// IntentTaken counts one intent taken.
func (m *Metrics) IntentTaken() { m.intents.Inc() }

// ClockOffset sets the measured clock offset; the series appears with the
// first one.
func (m *Metrics) ClockOffset(d time.Duration) {
	m.clockOffset.Set(d.Seconds())
	m.clockOnce.Do(func() { m.reg.Register(m.clockOffset) })
}
