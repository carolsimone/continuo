// Package metrics holds run-controller's own Prometheus series.
package metrics

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/run-controller/service/ports"
	"github.com/prometheus/client_golang/prometheus"
)

// RunMetrics counts the runs run-controller's reconcile loop failed as stalled, gauges
// the runs that are cancelling, times how long a cancel takes, and records
// the node write leases run-controller grants: the tasks waiting, how long each
// granted task waited, the leases the lease waker repaired, and how each call
// of a command that creates or cancels a run ended. It counts the outcomes of
// the cron loop's fires and gauges the schedules scheduled, paused and unparsable.
// It counts the seed loads that create their table again and ended, and the seed loads
// the planner refused, by action and outcome, and the tasks of a seed reload a
// seed rule stopped, by reason, and times how long each view a seed load left
// missing or stale waited for its rebuild.
type RunMetrics struct {
	stalled           prometheus.Counter
	cancelling        prometheus.Gauge
	cancellingOverdue prometheus.Gauge
	cancelSeconds     prometheus.Histogram
	leaseWaiters      prometheus.Gauge
	leaseWaitSeconds  prometheus.Histogram
	leasesRepaired    prometheus.Counter
	commandRequests   *prometheus.CounterVec
	cronFires         *prometheus.CounterVec
	schedules         *prometheus.GaugeVec
	seedReloads       *prometheus.CounterVec
	seedReloadStops   *prometheus.CounterVec
	viewOutageSeconds prometheus.Histogram
}

var (
	_ ports.RunMetrics        = (*RunMetrics)(nil)
	_ ports.SeedReloadMetrics = (*RunMetrics)(nil)
)

// The label values of the seed reload series, each exported at 0 from boot.
var (
	seedReloadActions  = []string{"load", "full_refresh"}
	seedReloadOutcomes = []string{"loaded", "stopped", "refused", "failed"}
	seedReloadReasons  = []model.FailureReason{
		model.FailureReasonUnownedDependents,
		model.FailureReasonEngineMismatch,
		model.FailureReasonSeedFullRefreshDisabled,
		model.FailureReasonSeedFullRefreshUndefined,
		model.FailureReasonFullRefreshUndefined,
		model.FailureReasonSeedFullRefreshMacroConflict,
		model.FailureReasonSeedLoadMacroConflict,
		model.FailureReasonSeedTableReplaceUnsupported,
		model.FailureReasonSeedLoadRefused,
	}
)

// NewRunMetrics registers continuo_runs_stalled_total, continuo_runs_cancelling,
// continuo_runs_cancelling_overdue, continuo_run_cancel_seconds,
// continuo_node_lease_waiters, continuo_node_lease_wait_seconds,
// continuo_node_leases_repaired_total, continuo_command_requests_total,
// continuo_cron_fires_total, continuo_schedules, continuo_seed_reloads_total,
// continuo_seed_reload_stops_total and continuo_view_outage_seconds on reg.
func NewRunMetrics(reg *pkgmetrics.Registry) *RunMetrics {
	m := &RunMetrics{
		stalled: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuo_runs_stalled_total",
			Help: "Runs run-controller failed as stalled: no attempt in flight and no progress for five minutes, which only a defect in run-controller causes.",
		}),
		cancelling: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_runs_cancelling",
			Help: "Runs that are cancelling: cancelled, with attempts execution-controller has not yet reported stopped.",
		}),
		cancellingOverdue: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_runs_cancelling_overdue",
			Help: "Cancelling runs whose cancel is older than the overdue limit and still waits for attempts to stop.",
		}),
		cancelSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuo_run_cancel_seconds",
			Help:    "Seconds from a run's cancel to its end as cancelled.",
			Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 900, 1800, 3600},
		}),
		leaseWaiters: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "continuo_node_lease_waiters",
			Help: "Tasks waiting for the write lease on their node, which another run's task holds while it writes the node.",
		}),
		leaseWaitSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuo_node_lease_wait_seconds",
			Help:    "Seconds a task waited for the write lease on its node before run-controller granted it.",
			Buckets: []float64{1, 5, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400},
		}),
		leasesRepaired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "continuo_node_leases_repaired_total",
			Help: "Node write leases the lease waker deleted because their task had ended without releasing them, which only a defect in run-controller causes.",
		}),
		commandRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_command_requests_total",
			Help: "Calls of the commands that create or cancel a run, by command and outcome: created, replayed (a repeat of a request id answered from the first call), conflict (a request id reused with other parameters) or no_run (the command acted on no run).",
		}, []string{"command", "outcome"}),
		cronFires: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_cron_fires_total",
			Help: "Fires of the schedules' crons, by outcome: started (a run started), skipped_active (the schedule's previous run is still active), skipped_maintenance (maintenance mode is on), empty_selection (a failed run recorded, the live release giving the schedule nothing to run), invalid_node_type (a failed run recorded, the schedule's selection holding a node of a type the node_type vocabulary does not declare), missed (the older slots the fire of the latest one left unfired, one per slot and at most 1000 per fire), or failed (a fire that returned an error or did not end within 30 seconds, rolled back and left its slot due for a later pass, counted once per pass that tries it).",
		}, []string{"outcome"}),
		schedules: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "continuo_schedules",
			Help: "Schedules with a cron, of every tenant, by state: scheduled, paused, or unparsable (the stored cron or timezone no longer parses, paused or not, so the schedule never fires until an operator saves a new cron over it or removes it).",
		}, []string{"state"}),
		seedReloads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_seed_reloads_total",
			Help: "Seed loads that create the seed's table again (a seed task with a dependents check) that ended, and seed loads the planner refused, by action (load, or full_refresh when the seed's task fully refreshed it) and outcome: loaded, stopped (a seed rule stopped it before it changed the seed's table: its dependents check found an object outside continuo nobody acknowledged, the project defines a macro continuo adds, the seed's Trino catalog cannot replace a table, or continuo-dbt refused the seed load), refused (no command can apply the load, so it never started a container) or failed. A seed load that keeps its table is not counted.",
		}, []string{"action", "outcome"}),
		seedReloadStops: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_seed_reload_stops_total",
			Help: "Seed loads, and rebuilds of a view after a seed's load or the run of a Python node, that a seed rule stopped before they changed the warehouse, by failure reason: unowned_dependents, engine_mismatch, seed_full_refresh_disabled, seed_full_refresh_undefined, full_refresh_undefined, seed_full_refresh_macro_conflict, seed_load_macro_conflict, seed_table_replace_unsupported or seed_load_refused.",
		}, []string{"reason"}),
		viewOutageSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "continuo_view_outage_seconds",
			Help:    "Seconds a view stayed missing or stale, from the commit of the seed's load, or of the run of the Python node, that created the table it reads again until a task of the view succeeded.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600, 86400},
		}),
	}
	for _, action := range seedReloadActions {
		for _, outcome := range seedReloadOutcomes {
			m.seedReloads.WithLabelValues(action, outcome)
		}
	}
	for _, reason := range seedReloadReasons {
		m.seedReloadStops.WithLabelValues(string(reason))
	}
	reg.Register(m.stalled, m.cancelling, m.cancellingOverdue, m.cancelSeconds, m.leaseWaiters, m.leaseWaitSeconds, m.leasesRepaired,
		m.commandRequests, m.cronFires, m.schedules, m.seedReloads, m.seedReloadStops, m.viewOutageSeconds)
	return m
}

// RunStalled counts one run failed as stalled.
func (m *RunMetrics) RunStalled() { m.stalled.Inc() }

// RunsCancelling sets the cancelling gauges.
func (m *RunMetrics) RunsCancelling(total, overdue int) {
	m.cancelling.Set(float64(total))
	m.cancellingOverdue.Set(float64(overdue))
}

// RunCancelled observes the seconds a run took from its cancel to its end.
func (m *RunMetrics) RunCancelled(after time.Duration) { m.cancelSeconds.Observe(after.Seconds()) }

// LeaseWaiters sets the gauge of the tasks waiting for a node lease.
func (m *RunMetrics) LeaseWaiters(n int) { m.leaseWaiters.Set(float64(n)) }

// LeaseGranted observes the seconds a granted task waited for its lease.
func (m *RunMetrics) LeaseGranted(waited time.Duration) { m.leaseWaitSeconds.Observe(waited.Seconds()) }

// LeaseRepaired counts one repaired lease.
func (m *RunMetrics) LeaseRepaired() { m.leasesRepaired.Inc() }

// CommandRequest counts one call of command under its outcome.
func (m *RunMetrics) CommandRequest(command, outcome string) {
	m.commandRequests.WithLabelValues(command, outcome).Inc()
}

// CronFire counts one fire outcome of a schedule's cron.
func (m *RunMetrics) CronFire(outcome string) { m.cronFires.WithLabelValues(outcome).Inc() }

// CronFires adds n to a fire outcome of a schedule's cron.
func (m *RunMetrics) CronFires(outcome string, n int) {
	m.cronFires.WithLabelValues(outcome).Add(float64(n))
}

// Schedules sets the gauges of the scheduled, the paused and the unparsable
// schedules.
func (m *RunMetrics) Schedules(scheduled, paused, unparsable int) {
	m.schedules.WithLabelValues("scheduled").Set(float64(scheduled))
	m.schedules.WithLabelValues("paused").Set(float64(paused))
	m.schedules.WithLabelValues("unparsable").Set(float64(unparsable))
}

// SeedReloadEnded counts one seed load that ended with outcome.
func (m *RunMetrics) SeedReloadEnded(action, outcome string) {
	m.seedReloads.WithLabelValues(action, outcome).Inc()
}

// SeedReloadStopped counts one task of a seed reload a seed rule stopped for
// reason.
func (m *RunMetrics) SeedReloadStopped(reason string) {
	m.seedReloadStops.WithLabelValues(reason).Inc()
}

// ViewRebuilt observes the seconds a view stayed missing or stale until its
// rebuild succeeded.
func (m *RunMetrics) ViewRebuilt(after time.Duration) { m.viewOutageSeconds.Observe(after.Seconds()) }
