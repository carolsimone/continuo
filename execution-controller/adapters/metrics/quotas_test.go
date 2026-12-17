package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// countedQuotas reads back what a Quotas counted, from its counters.
type countedQuotas struct{ *Quotas }

func (c countedQuotas) FileBytesOf(tenant, direction string) float64 {
	return testutil.ToFloat64(c.fileBytes.WithLabelValues(tenant, direction))
}

func (c countedQuotas) OutputBytesOf(tenant string) float64 {
	return testutil.ToFloat64(c.outputBytes.WithLabelValues(tenant))
}

func (c countedQuotas) WaitedOf(tenant, quota string) time.Duration {
	return time.Duration(testutil.ToFloat64(c.waited.WithLabelValues(tenant, quota)) * float64(time.Second))
}

// Quotas counts each tenant's bytes and waits under its own labels, as every
// ports.QuotaMetrics does.
func TestQuotas_HoldTheQuotaMetricsContract(t *testing.T) {
	portstest.RunQuotaMetricsContract(t, func(*testing.T) portstest.QuotaCounts {
		return countedQuotas{NewQuotas(pkgmetrics.New("execution-controller"))}
	})
}
