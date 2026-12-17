package metrics

import (
	"context"
	"errors"
	"math"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

type statuses struct {
	rows []workerconn.Status
	at   time.Time
	err  error
}

func (s statuses) Statuses(context.Context) ([]workerconn.Status, time.Time, error) {
	return s.rows, s.at, s.err
}

func scrape(reg *pkgmetrics.Registry) string {
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return rec.Body.String()
}

func requireLines(t *testing.T, body string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(body, w+"\n") {
			t.Errorf("missing %q in\n%s", w, body)
		}
	}
}

// Every worker's connection, lease age, takeovers, clock offset, disconnects
// by reason, offline spells and refused Runs by rule are read from the
// database when scraped, each naming the tenant and the worker. A connected
// worker is 1, an offline one 0; every disconnect reason and every refusal
// rule is exported, at 0 before its first.
func TestWorkerCollector_ExportsEveryWorkerFromTheDatabase(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, statuses{at: now, rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, Connected: true,
			RenewedAt: now.Add(-5 * time.Second), Takeovers: 2,
			CheckReport: workerconn.CheckReport{ClockOffset: workerconn.ClockOffset{Seconds: -1.5, Known: true}},
			Disconnects: map[workerconn.DisconnectReason]uint64{workerconn.DisconnectMissedHeartbeats: 3},
			Refusals:    map[pkgmodel.WorkerRefusal]uint64{pkgmodel.WorkerRefusalImageNotAllowed: 4},
			OfflineSpells: []workerconn.OfflineBucket{{UpperBound: 5, Spells: 2, Seconds: 4},
				{UpperBound: math.Inf(1), Spells: 1, Seconds: 100000}}},
		{Identity: workerconn.Identity{TenantID: "globex", WorkerID: "edge"}, RenewedAt: now.Add(-3 * time.Minute)},
	}})

	body := scrape(reg)

	requireLines(t, body,
		`continuo_worker_connected{component="execution-controller",tenant="acme",worker="worker"} 1`,
		`continuo_worker_connected{component="execution-controller",tenant="globex",worker="edge"} 0`,
		`continuo_worker_lease_age_seconds{component="execution-controller",tenant="acme",worker="worker"} 5`,
		`continuo_worker_lease_age_seconds{component="execution-controller",tenant="globex",worker="edge"} 180`,
		`continuo_worker_takeovers_total{component="execution-controller",tenant="acme",worker="worker"} 2`,
		`continuo_worker_takeovers_total{component="execution-controller",tenant="globex",worker="edge"} 0`,
		`continuo_worker_clock_offset_seconds{component="execution-controller",tenant="acme",worker="worker"} -1.5`,
		`continuo_worker_disconnects_total{component="execution-controller",reason="missed_heartbeats",tenant="acme",worker="worker"} 3`,
		`continuo_worker_disconnects_total{component="execution-controller",reason="worker_closed",tenant="acme",worker="worker"} 0`,
		`continuo_worker_disconnects_total{component="execution-controller",reason="error",tenant="globex",worker="edge"} 0`,
		`continuo_worker_offline_seconds_bucket{component="execution-controller",tenant="acme",worker="worker",le="1"} 0`,
		`continuo_worker_offline_seconds_bucket{component="execution-controller",tenant="acme",worker="worker",le="5"} 2`,
		`continuo_worker_offline_seconds_bucket{component="execution-controller",tenant="acme",worker="worker",le="86400"} 2`,
		`continuo_worker_offline_seconds_bucket{component="execution-controller",tenant="acme",worker="worker",le="+Inf"} 3`,
		`continuo_worker_offline_seconds_sum{component="execution-controller",tenant="acme",worker="worker"} 100004`,
		`continuo_worker_offline_seconds_count{component="execution-controller",tenant="acme",worker="worker"} 3`,
		`continuo_worker_offline_seconds_count{component="execution-controller",tenant="globex",worker="edge"} 0`,
		`continuo_worker_refused_attempts_total{component="execution-controller",rule="image_not_allowed",tenant="acme",worker="worker"} 4`,
		`continuo_worker_refused_attempts_total{component="execution-controller",rule="deadline_over_cap",tenant="acme",worker="worker"} 0`,
		`continuo_worker_refused_attempts_total{component="execution-controller",rule="recipe_unsupported",tenant="globex",worker="edge"} 0`,
	)
	if strings.Contains(body, `continuo_worker_clock_offset_seconds{component="execution-controller",tenant="globex"`) {
		t.Error("a worker that reported no clock offset exports none")
	}
}

// A lease taken before execution-controller recorded its renewals has no
// age to export.
func TestWorkerCollector_LeavesOutAnUnknownLeaseAge(t *testing.T) {
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, statuses{at: time.Now(), rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}}}})

	body := scrape(reg)

	requireLines(t, body, `continuo_worker_connected{component="execution-controller",tenant="acme",worker="worker"} 0`)
	if strings.Contains(body, "continuo_worker_lease_age_seconds{") {
		t.Error("an unknown lease age is exported")
	}
}

// A failed read leaves the workers' series out of the scrape instead of
// failing it.
func TestWorkerCollector_AFailedReadLeavesTheSeriesOut(t *testing.T) {
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, statuses{err: errors.New("database down")})

	body := scrape(reg)

	if strings.Contains(body, "continuo_worker_connected{") {
		t.Error("a failed read exported workers")
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Error("a failed read failed the whole scrape")
	}
}

// Whether each worker is ready, and the last result of each of its checks,
// are exported as the worker last reported them: a passed check 1, a failed
// one or one not run yet 0, and a check the worker did not report not at
// all.
func TestWorkerCollector_ExportsReadinessAndEachCheck(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, statuses{at: now, rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, Connected: true, RenewedAt: now,
			CheckReport: workerconn.CheckReport{Ready: false, FailedCheck: "warehouse", Checks: []workerconn.CheckResult{
				{Check: pkgmodel.WorkerCheckKubernetesPermissions, Passed: true, CheckedAt: now},
				{Check: pkgmodel.WorkerCheckWarehouse, Problem: "the login of sales (warehouse) cannot reach the warehouse", CheckedAt: now},
				{Check: pkgmodel.WorkerCheckQuota, Problem: "not checked yet"}}}},
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "ready"}, RenewedAt: now, CheckReport: workerconn.CheckReport{Ready: true}},
	}})

	body := scrape(reg)

	requireLines(t, body,
		`continuo_worker_ready{component="execution-controller",tenant="acme",worker="worker"} 0`,
		`continuo_worker_ready{component="execution-controller",tenant="acme",worker="ready"} 1`,
		`continuo_worker_check{check="kubernetes_permissions",component="execution-controller",tenant="acme",worker="worker"} 1`,
		`continuo_worker_check{check="warehouse",component="execution-controller",tenant="acme",worker="worker"} 0`,
		`continuo_worker_check{check="quota",component="execution-controller",tenant="acme",worker="worker"} 0`,
	)
	if strings.Contains(body, `continuo_worker_check{check="images"`) || strings.Contains(body, `worker="ready"} 1`+"\n"+`continuo_worker_check{check=`) {
		t.Errorf("a check the worker did not report is exported:\n%s", body)
	}
}

// A check the worker's settings switch off never runs, so it has no result to
// export and no series: an alert on a check at 0 never fires for it.
func TestWorkerCollector_ExportsNoSeriesForACheckThatIsOff(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	reg := pkgmetrics.New("execution-controller")
	NewWorkerCollector(reg, statuses{at: now, rows: []workerconn.Status{
		{Identity: workerconn.Identity{TenantID: "acme", WorkerID: "worker"}, Connected: true, RenewedAt: now,
			CheckReport: workerconn.CheckReport{Ready: true, Checks: []workerconn.CheckResult{
				{Check: pkgmodel.WorkerCheckQuota, Passed: true, CheckedAt: now},
				{Check: pkgmodel.WorkerCheckNetworkPolicy, Off: true, Problem: "switched off: no Job network policy"}}}},
	}})

	body := scrape(reg)

	requireLines(t, body, `continuo_worker_check{check="quota",component="execution-controller",tenant="acme",worker="worker"} 1`)
	if strings.Contains(body, `continuo_worker_check{check="network_policy"`) {
		t.Errorf("a check that is off is exported:\n%s", body)
	}
}
