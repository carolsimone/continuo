package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// Quotas counts, per tenant, the bytes of files, and of live output and live
// numbers together, the tenant's quota let through this instance's worker port,
// and the time it held the tenant's worker back.
type Quotas struct {
	fileBytes   *prometheus.CounterVec
	outputBytes *prometheus.CounterVec
	waited      *prometheus.CounterVec
}

var _ ports.QuotaMetrics = (*Quotas)(nil)

// NewQuotas registers continuo_tenant_file_bytes_total,
// continuo_tenant_output_bytes_total and continuo_tenant_quota_wait_seconds_total
// on reg.
func NewQuotas(reg *pkgmetrics.Registry) *Quotas {
	q := &Quotas{
		fileBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_tenant_file_bytes_total",
			Help: "Bytes of files a tenant's worker fetched from or delivered to this execution-controller instance.",
		}, []string{"tenant", "direction"}),
		outputBytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_tenant_output_bytes_total",
			Help: "Bytes of live output and live numbers a tenant's worker sent this execution-controller instance.",
		}, []string{"tenant"}),
		waited: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "continuo_tenant_quota_wait_seconds_total",
			Help: "Seconds a tenant's quota held its worker's streams back on this execution-controller instance, by quota.",
		}, []string{"tenant", "quota"}),
	}
	reg.Register(q.fileBytes, q.outputBytes, q.waited)
	return q
}

// FileBytes counts n bytes of a file tenant's worker moved in direction.
func (q *Quotas) FileBytes(tenant, direction string, n int) {
	q.fileBytes.WithLabelValues(tenant, direction).Add(float64(n))
}

// OutputBytes counts n bytes of tenant's live output or live numbers.
func (q *Quotas) OutputBytes(tenant string, n int) {
	q.outputBytes.WithLabelValues(tenant).Add(float64(n))
}

// Waited counts d, a time quota held tenant's worker back.
func (q *Quotas) Waited(tenant, quota string, d time.Duration) {
	q.waited.WithLabelValues(tenant, quota).Add(d.Seconds())
}
