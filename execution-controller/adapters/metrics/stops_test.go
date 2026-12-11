package metrics

import (
	"testing"

	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestStops_CountsStoppedAttempts(t *testing.T) {
	s := NewStops(pkgmetrics.New("execution-controller"))
	s.AttemptStopped()
	s.AttemptStopped()
	if got := testutil.ToFloat64(s.stopped); got != 2 {
		t.Fatalf("stopped = %v, want 2", got)
	}
}
