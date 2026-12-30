package metrics

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus"
)

// workerScrapeTimeout bounds the database reads one scrape makes.
const workerScrapeTimeout = 5 * time.Second

// WorkerCollector exports each worker's connection, read from the database
// at every scrape, so every execution-controller instance exports the same
// values and a worker whose connection no instance holds shows as 0 on all of
// them. Every series names the tenant and the worker.
type WorkerCollector struct {
	source      repository.WorkerStatusReader
	connected   *prometheus.Desc
	disconnects *prometheus.Desc
	offline     *prometheus.Desc
	leaseAge    *prometheus.Desc
	takeovers   *prometheus.Desc
	clockOffset *prometheus.Desc
	refusals    *prometheus.Desc
	ready       *prometheus.Desc
	check       *prometheus.Desc
}

// NewWorkerCollector registers the workers' series on reg, read through
// source: continuo_worker_connected, continuo_worker_disconnects_total,
// continuo_worker_offline_seconds, continuo_worker_lease_age_seconds,
// continuo_worker_takeovers_total, continuo_worker_clock_offset_seconds,
// continuo_worker_refused_attempts_total, continuo_worker_ready and
// continuo_worker_check.
func NewWorkerCollector(reg *pkgmetrics.Registry, source repository.WorkerStatusReader) *WorkerCollector {
	labels := []string{"tenant", "worker"}
	c := &WorkerCollector{source: source,
		connected: prometheus.NewDesc("continuo_worker_connected",
			"1 while the worker has a working connection (a connection holds its lease and the lease is valid), 0 otherwise.", labels, nil),
		disconnects: prometheus.NewDesc("continuo_worker_disconnects_total",
			"Connections of the worker that ended, by reason.", []string{"tenant", "worker", "reason"}, nil),
		offline: prometheus.NewDesc("continuo_worker_offline_seconds",
			"How long each spell without a working connection lasted, recorded when the worker connects again.", labels, nil),
		leaseAge: prometheus.NewDesc("continuo_worker_lease_age_seconds",
			"Seconds since the worker's lease was last taken or renewed, by the database's clock.", labels, nil),
		takeovers: prometheus.NewDesc("continuo_worker_takeovers_total",
			"Connections of the worker that kept sending messages after a newer connection took its lease: two processes hold the worker's key.", labels, nil),
		clockOffset: prometheus.NewDesc("continuo_worker_clock_offset_seconds",
			"The worker's clock minus the database's clock, as the worker last reported it; positive when the worker is ahead.", labels, nil),
		refusals: prometheus.NewDesc("continuo_worker_refused_attempts_total",
			"Attempts the worker refused, by the worker_refusal word of the rule, counted when execution-controller stored the refused exit record.",
			[]string{"tenant", "worker", "rule"}, nil),
		ready: prometheus.NewDesc("continuo_worker_ready",
			"1 while the worker reports itself ready (it takes work: every start-up check has passed at once since it started, its customer has not paused it, and its bucket, file folder, policy file, maximum Job size and clock pass), 0 otherwise, as it last reported on its current or last connection.",
			labels, nil),
		check: prometheus.NewDesc("continuo_worker_check",
			"The last result of each of the worker's checks, as it last reported it: 1 passed, 0 failed or not run yet; a check its settings switch off has no series.",
			[]string{"tenant", "worker", "check"}, nil),
	}
	reg.Register(c)
	return c
}

// Describe sends the descriptors of every workers' series.
func (c *WorkerCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.connected, c.disconnects, c.offline, c.leaseAge, c.takeovers, c.clockOffset, c.refusals, c.ready, c.check} {
		ch <- d
	}
}

// Collect reads every worker's connection and sends its series. A failed read
// sends an invalid metric, which leaves the workers' series out of the scrape
// and keeps the rest of it.
func (c *WorkerCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), workerScrapeTimeout)
	defer cancel()
	statuses, now, err := c.source.Statuses(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.connected, err)
		return
	}
	for _, s := range statuses {
		tenant, worker := s.TenantID, s.WorkerID
		connected := 0.0
		if s.Connected {
			connected = 1
		}
		ch <- prometheus.MustNewConstMetric(c.connected, prometheus.GaugeValue, connected, tenant, worker)
		for _, reason := range workerconn.DisconnectReasons() {
			ch <- prometheus.MustNewConstMetric(c.disconnects, prometheus.CounterValue,
				float64(s.Disconnects[reason]), tenant, worker, string(reason))
		}
		h := workerconn.OfflineHistogram(s.OfflineSpells, workerconn.OfflineSpellBounds)
		ch <- prometheus.MustNewConstHistogram(c.offline, h.Count, h.Sum, h.Cumulative, tenant, worker)
		if age, ok := s.LeaseAge(now); ok {
			ch <- prometheus.MustNewConstMetric(c.leaseAge, prometheus.GaugeValue, age.Seconds(), tenant, worker)
		}
		ch <- prometheus.MustNewConstMetric(c.takeovers, prometheus.CounterValue, float64(s.Takeovers), tenant, worker)
		for _, rule := range pkgmodel.WorkerRefusals() {
			ch <- prometheus.MustNewConstMetric(c.refusals, prometheus.CounterValue, float64(s.Refusals[rule]), tenant, worker, string(rule))
		}
		if s.ClockOffset.Known {
			ch <- prometheus.MustNewConstMetric(c.clockOffset, prometheus.GaugeValue, s.ClockOffset.Seconds, tenant, worker)
		}
		ready := 0.0
		if s.Ready {
			ready = 1
		}
		ch <- prometheus.MustNewConstMetric(c.ready, prometheus.GaugeValue, ready, tenant, worker)
		for _, res := range s.Checks {
			if res.Off {
				// A check that is off never runs: it has no result to export.
				continue
			}
			passed := 0.0
			if res.Passed {
				passed = 1
			}
			ch <- prometheus.MustNewConstMetric(c.check, prometheus.GaugeValue, passed, tenant, worker, string(res.Check))
		}
	}
}
