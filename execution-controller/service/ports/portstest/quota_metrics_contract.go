package portstest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// QuotaCounts is a ports.QuotaMetrics with a way to read back what it
// counted.
type QuotaCounts interface {
	ports.QuotaMetrics
	// FileBytesOf is the bytes of files counted for tenant in direction.
	FileBytesOf(tenant, direction string) float64
	// OutputBytesOf is the bytes of live output and live numbers counted for
	// tenant.
	OutputBytesOf(tenant string) float64
	// WaitedOf is the time counted as tenant's waits on quota.
	WaitedOf(tenant, quota string) time.Duration
}

// RunQuotaMetricsContract holds the metrics newCounts builds to the behaviour
// every ports.QuotaMetrics shares: each count adds up per tenant and per
// label, and one tenant's counts are never another's. Each test gets metrics
// of its own, holding no count, from newCounts.
func RunQuotaMetricsContract(t *testing.T, newCounts func(t *testing.T) QuotaCounts) {
	t.Helper()
	t.Run("file bytes add up per tenant and direction", func(t *testing.T) {
		c := newCounts(t)
		c.FileBytes("acme", "fetch", 1024)
		c.FileBytes("acme", "fetch", 1024)
		c.FileBytes("acme", "deliver", 512)
		c.FileBytes("globex", "fetch", 7)

		assert.InDelta(t, 2048, c.FileBytesOf("acme", "fetch"), 0)
		assert.InDelta(t, 512, c.FileBytesOf("acme", "deliver"), 0)
		assert.InDelta(t, 7, c.FileBytesOf("globex", "fetch"), 0)
		assert.Zero(t, c.FileBytesOf("globex", "deliver"))
	})
	t.Run("output bytes add up per tenant", func(t *testing.T) {
		c := newCounts(t)
		c.OutputBytes("acme", 100)
		c.OutputBytes("acme", 28)

		assert.InDelta(t, 128, c.OutputBytesOf("acme"), 0)
		assert.Zero(t, c.OutputBytesOf("globex"))
	})
	t.Run("waits add up per tenant and quota", func(t *testing.T) {
		c := newCounts(t)
		c.Waited("acme", "file_bytes", time.Second)
		c.Waited("acme", "file_bytes", 500*time.Millisecond)
		c.Waited("acme", "output_bytes", time.Second)

		assert.Equal(t, 1500*time.Millisecond, c.WaitedOf("acme", "file_bytes"))
		assert.Equal(t, time.Second, c.WaitedOf("acme", "output_bytes"))
		assert.Zero(t, c.WaitedOf("globex", "file_bytes"))
	})
}
