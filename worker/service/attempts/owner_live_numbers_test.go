package attempts_test

import (
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeLiveNumbers keeps, by attempt, the numbers the owner told last and whether
// the owner released the attempt. Its real counterpart, livenumbers.Service, is a use
// case with no dependency a test cannot run, tested on its own over a fake
// execution-controller.
type fakeLiveNumbers struct {
	mu       sync.Mutex
	last     map[string]pkgmodel.LiveNumbers
	released map[string]bool
}

func newFakeLiveNumbers() *fakeLiveNumbers {
	return &fakeLiveNumbers{last: map[string]pkgmodel.LiveNumbers{}, released: map[string]bool{}}
}

func (l *fakeLiveNumbers) Told(att string, numbers pkgmodel.LiveNumbers) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.last[att] = numbers
}

func (l *fakeLiveNumbers) Release(att string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.released[att] = true
}

func (l *fakeLiveNumbers) state(att string) (pkgmodel.LiveNumbers, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.last[att], l.released[att]
}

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
	told, released := r.numbers.state("a-1")
	assert.Equal(t, pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntimeStart, SoFar: soFar}, told)
	assert.False(t, released)

	r.keeps(t, withCode(sentAt(2*time.Second), 1500*time.Millisecond))
	told, _ = r.numbers.state("a-1")
	assert.Equal(t, pkgmodel.AttemptStageRuntimeWork, told.Stage)

	release := r.endsUpToTheSeal(t, ended(0))
	require.False(t, r.owner.KeepTelemetry(firstPod, lastSend(sentAt(3*time.Second))))
	told, released = r.numbers.state("a-1")
	assert.Equal(t, pkgmodel.AttemptStageRuntimeWork, told.Stage, "a send the owner refused tells nothing")
	assert.False(t, released)
	close(release)
	r.nextExit(t)
	require.Eventually(t, func() bool { _, released := r.numbers.state("a-1"); return released }, 5*time.Second, time.Millisecond)
}
