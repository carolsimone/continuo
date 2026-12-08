package workerprotocol_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

// A worker whose clock is as far off as it may be (ClockOffsetLimit) still
// leaves 20 seconds of the margin for its answer to reach
// execution-controller before the attempt is failed, so the worker never
// starts a Job execution-controller has already given up on.
func TestTheUnansweredRunMarginOutlastsTheClockOffsetLimit(t *testing.T) {
	if left := workerprotocol.UnansweredRunMargin - workerprotocol.ClockOffsetLimit; left < 20*time.Second {
		t.Fatalf("the margin leaves %s for the answer once the clock is %s off; it needs at least 20s",
			left, workerprotocol.ClockOffsetLimit)
	}
}
