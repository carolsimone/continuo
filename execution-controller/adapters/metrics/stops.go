// Package metrics holds execution-controller's own Prometheus series.
package metrics

import (
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// Stops counts the attempts reported stopped because their run was
// cancelled.
type Stops struct {
	stopped prometheus.Counter
}

var _ ports.StopMetrics = (*Stops)(nil)

// NewStops registers continuo_attempts_stopped_total on reg.
func NewStops(reg *pkgmetrics.Registry) *Stops {
	s := &Stops{stopped: prometheus.NewCounter(prometheus.CounterOpts{
		Name: "continuo_attempts_stopped_total",
		Help: "Attempts reported stopped because their run was cancelled.",
	})}
	reg.Register(s.stopped)
	return s
}

// AttemptStopped counts an attempt reported stopped.
func (s *Stops) AttemptStopped() { s.stopped.Inc() }
