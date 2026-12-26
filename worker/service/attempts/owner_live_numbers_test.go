package attempts_test

import (
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Each send of a running attempt's pod tells the attempt's live numbers, the
// container's numbers and the runtime's together. Once the exit record took the
// numbers no send tells any more, and the attempt is released when the record is
// sealed.
func TestEverySendTellsTheLiveNumbersUntilTheExitRecordTookThem(t *testing.T) {
	r, _ := runningOnMachine(t, attempts.Config{Check: time.Hour})

	r.keeps(t, used(time.Second, time.Second, 100), sentAt(time.Second))

	soFar := pkgmodel.NodeTelemetry{CPUTime: new(time.Second), MemoryPeakBytes: new(int64(100)),
		RuntimeStart: new(time.Second), WarehouseTime: new(time.Second), RuntimeWork: new(time.Second),
		QueryTotals: []pkgmodel.QueryTotals{{Kind: "SELECT", Count: 1, Time: time.Second}},
		Queries:     []pkgmodel.ListedQuery{{Position: 1, Kind: "SELECT", Time: time.Second}}}
	told, _ := r.numbers.Newest("a-1")
	assert.Equal(t, pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntimeStart, SoFar: soFar}, told)

	r.keeps(t, withCode(sentAt(2*time.Second), 1500*time.Millisecond))
	told, _ = r.numbers.Newest("a-1")
	assert.Equal(t, pkgmodel.AttemptStageRuntimeWork, told.Stage)

	release := r.endsUpToTheSeal(t, ended(0))
	require.False(t, r.owner.KeepTelemetry(firstPod, lastSend(sentAt(3*time.Second))))
	told, _ = r.numbers.Newest("a-1")
	assert.Equal(t, pkgmodel.AttemptStageRuntimeWork, told.Stage, "a send the owner refused tells nothing")
	assert.False(t, r.numbers.Released("a-1"), "the record is not sealed yet")
	close(release)
	r.nextExit(t)
	require.Eventually(t, func() bool { return r.numbers.Released("a-1") }, 5*time.Second, time.Millisecond)
}
