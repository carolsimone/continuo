package fakes_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/ports/portstest"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
)

// The fake quota metrics hold the behaviour every ports.QuotaMetrics shares,
// as metrics.Quotas does (TestQuotas_HoldTheQuotaMetricsContract).
func TestFakeQuotaMetrics_HoldTheQuotaMetricsContract(t *testing.T) {
	portstest.RunQuotaMetricsContract(t, func(*testing.T) portstest.QuotaCounts {
		return fakes.NewFakeQuotaMetrics()
	})
}
