package workerprotocol_test

import (
	"slices"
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

// execution-controller takes a worker of the version it speaks itself, and of
// each older one it still takes it knows whether that worker runs the empty SQL
// step.
func TestTheAcceptedVersionsEndWithTheCurrentOne(t *testing.T) {
	accepted := workerprotocol.AcceptedVersions()
	if !slices.IsSorted(accepted) || accepted[len(accepted)-1] != workerprotocol.ProtocolVersion {
		t.Fatalf("AcceptedVersions() = %v; want it sorted and ending with %d", accepted, workerprotocol.ProtocolVersion)
	}
	if !slices.Contains(accepted, workerprotocol.EmptyRunVersion) {
		t.Fatalf("AcceptedVersions() = %v; want it to hold %d", accepted, workerprotocol.EmptyRunVersion)
	}
}
