package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
)

// Each tenant's file bytes, output bytes and the time its quota held it back
// are counted under its own tenant label.
func TestQuotas_CountEachTenantsBytesAndWaits(t *testing.T) {
	q := NewQuotas(pkgmetrics.New("execution-controller"))
	q.FileBytes("acme", "fetch", 1024)
	q.FileBytes("acme", "fetch", 1024)
	q.FileBytes("acme", "deliver", 512)
	q.FileBytes("globex", "fetch", 7)
	q.OutputBytes("acme", 100)
	q.Waited("acme", "file_bytes", 1500*time.Millisecond)

	assert.Equal(t, 2048.0, testutil.ToFloat64(q.fileBytes.WithLabelValues("acme", "fetch")))
	assert.Equal(t, 512.0, testutil.ToFloat64(q.fileBytes.WithLabelValues("acme", "deliver")))
	assert.Equal(t, 7.0, testutil.ToFloat64(q.fileBytes.WithLabelValues("globex", "fetch")))
	assert.Equal(t, 100.0, testutil.ToFloat64(q.outputBytes.WithLabelValues("acme")))
	assert.Equal(t, 1.5, testutil.ToFloat64(q.waited.WithLabelValues("acme", "file_bytes")))
}
