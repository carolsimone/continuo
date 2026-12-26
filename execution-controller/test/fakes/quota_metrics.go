package fakes

import (
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeQuotaMetrics is a ports.QuotaMetrics that keeps its counts in memory,
// held to the Prometheus adapter's behaviour by
// portstest.RunQuotaMetricsContract.
type FakeQuotaMetrics struct {
	mu     sync.Mutex
	files  map[string]float64
	output map[string]float64
	waited map[string]time.Duration
}

var _ ports.QuotaMetrics = (*FakeQuotaMetrics)(nil)

// NewFakeQuotaMetrics returns metrics holding no count.
func NewFakeQuotaMetrics() *FakeQuotaMetrics {
	return &FakeQuotaMetrics{files: map[string]float64{}, output: map[string]float64{}, waited: map[string]time.Duration{}}
}

// FileBytes counts n bytes of tenant's files in direction.
func (m *FakeQuotaMetrics) FileBytes(tenant, direction string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[tenant+"\x00"+direction] += float64(n)
}

// OutputBytes counts n bytes of tenant's live output or live numbers.
func (m *FakeQuotaMetrics) OutputBytes(tenant string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.output[tenant] += float64(n)
}

// Waited counts d as tenant's wait on quota.
func (m *FakeQuotaMetrics) Waited(tenant, quota string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waited[tenant+"\x00"+quota] += d
}

// FileBytesOf is the bytes of files counted for tenant in direction.
func (m *FakeQuotaMetrics) FileBytesOf(tenant, direction string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.files[tenant+"\x00"+direction]
}

// OutputBytesOf is the bytes of live output and live numbers counted for tenant.
func (m *FakeQuotaMetrics) OutputBytesOf(tenant string) float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.output[tenant]
}

// WaitedOf is the time counted as tenant's waits on quota.
func (m *FakeQuotaMetrics) WaitedOf(tenant, quota string) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.waited[tenant+"\x00"+quota]
}
