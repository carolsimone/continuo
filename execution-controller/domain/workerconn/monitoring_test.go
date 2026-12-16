package workerconn_test

import (
	"math"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
)

// Every reason a connection ends for is listed once, so the metrics can
// export each at 0 before the first disconnect.
func TestDisconnectReasons_ListEachReasonOnce(t *testing.T) {
	reasons := workerconn.DisconnectReasons()
	assert.ElementsMatch(t, []workerconn.DisconnectReason{
		workerconn.DisconnectMissedHeartbeats, workerconn.DisconnectWorkerClosed, workerconn.DisconnectShutdown,
		workerconn.DisconnectConnectionMaxAge, workerconn.DisconnectWorkerRemoved, workerconn.DisconnectStoppedReading,
		workerconn.DisconnectReplaced, workerconn.DisconnectError,
	}, reasons)
	seen := map[workerconn.DisconnectReason]bool{}
	for _, r := range reasons {
		assert.False(t, seen[r], "%s is listed twice", r)
		seen[r] = true
	}
}

// A Leave names why the connection ends, whoever closes it after.
func TestDisconnectReasonOfLeave(t *testing.T) {
	assert.Equal(t, workerconn.DisconnectShutdown, workerconn.DisconnectReasonOfLeave("shutdown"))
	assert.Equal(t, workerconn.DisconnectConnectionMaxAge, workerconn.DisconnectReasonOfLeave("connection_max_age"))
}

// The offline spells of a worker add up to a cumulative histogram over the
// bounds execution-controller exports: a stored bucket whose bound is not one
// of them counts in the smallest bound above it, and one above every bound
// only in the count.
func TestOfflineHistogram_AddsTheStoredBucketsUp(t *testing.T) {
	h := workerconn.OfflineHistogram([]workerconn.OfflineBucket{
		{UpperBound: 5, Spells: 2, Seconds: 6},
		{UpperBound: 60, Spells: 1, Seconds: 50},
		{UpperBound: 45, Spells: 1, Seconds: 40},
		{UpperBound: math.Inf(1), Spells: 1, Seconds: 200000},
	}, []float64{5, 60, 3600})

	assert.Equal(t, uint64(5), h.Count)
	assert.InDelta(t, 200096.0, h.Sum, 1e-9)
	assert.Equal(t, map[float64]uint64{5: 2, 60: 4, 3600: 4}, h.Cumulative)

	empty := workerconn.OfflineHistogram(nil, workerconn.OfflineSpellBounds)
	assert.Zero(t, empty.Count)
	assert.Len(t, empty.Cumulative, len(workerconn.OfflineSpellBounds))
}

// The bounds start under a reconnect's few seconds and reach a day.
func TestOfflineSpellBounds_RiseFromSecondsToADay(t *testing.T) {
	b := workerconn.OfflineSpellBounds
	for i := 1; i < len(b); i++ {
		assert.Less(t, b[i-1], b[i])
	}
	assert.LessOrEqual(t, b[0], 1.0)
	assert.Equal(t, (24 * time.Hour).Seconds(), b[len(b)-1])
}

// A lease's age is counted from its last renewal by the database's clock; a
// lease never renewed has none.
func TestStatus_LeaseAge(t *testing.T) {
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := workerconn.Status{RenewedAt: now.Add(-90 * time.Second)}
	age, ok := s.LeaseAge(now)
	assert.True(t, ok)
	assert.Equal(t, 90*time.Second, age)

	_, ok = workerconn.Status{}.LeaseAge(now)
	assert.False(t, ok)
}

// A report keeps one result per check, the first the worker sent, and drops
// a word outside the worker_check vocabulary: a second result of a check
// would export the same metric series twice and fail every scrape.
func TestOneResultPerCheck_KeepsTheFirstResultOfEachKnownCheck(t *testing.T) {
	at := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	got := workerconn.OneResultPerCheck([]workerconn.CheckResult{
		{Check: model.WorkerCheckWarehouse, Problem: "the login of sales cannot reach the warehouse", CheckedAt: at},
		{Check: "no_such_check", Passed: true},
		{Check: model.WorkerCheckImages, Passed: true, CheckedAt: at},
		{Check: model.WorkerCheckWarehouse, Passed: true, CheckedAt: at},
	})
	assert.Equal(t, []workerconn.CheckResult{
		{Check: model.WorkerCheckWarehouse, Problem: "the login of sales cannot reach the warehouse", CheckedAt: at},
		{Check: model.WorkerCheckImages, Passed: true, CheckedAt: at},
	}, got)
	assert.Nil(t, workerconn.OneResultPerCheck(nil))
}
