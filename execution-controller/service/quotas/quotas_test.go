package quotas

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
)

// recordedMetrics is a QuotaMetrics that keeps what it was told.
type recordedMetrics struct {
	mu     sync.Mutex
	bytes  map[string]int
	waited map[string]time.Duration
}

func newRecordedMetrics() *recordedMetrics {
	return &recordedMetrics{bytes: map[string]int{}, waited: map[string]time.Duration{}}
}

func (m *recordedMetrics) FileBytes(tenant, direction string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bytes[tenant+" file "+direction] += n
}

func (m *recordedMetrics) OutputBytes(tenant string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bytes[tenant+" output"] += n
}

func (m *recordedMetrics) Waited(tenant, quota string, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.waited[tenant+" "+quota] += d
}

// stillClock is a clock that does not move unless a sleep moves it, and that
// records each sleep it was asked for, so the token buckets are checked with
// no real waiting.
type stillClock struct {
	mu     sync.Mutex
	at     time.Time
	sleeps []time.Duration
}

func (c *stillClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.at
}

func (c *stillClock) sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sleeps = append(c.sleeps, d)
	c.at = c.at.Add(d)
	return nil
}

func (c *stillClock) slept() []time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]time.Duration(nil), c.sleeps...)
}

func limiterOf(quotas model.TenantQuotas, metrics *recordedMetrics) (*Limiter, *stillClock) {
	clock := &stillClock{at: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}
	l := New(quotas, metrics)
	l.now, l.sleep = clock.now, clock.sleep
	return l, clock
}

// acme at its stream cap waits for a slot, while globex gets one at once;
// the slot acme gives back goes to acme's waiting stream.
func TestLimiter_ATenantAtItsStreamCapWaitsWhileAnotherGetsOneAtOnce(t *testing.T) {
	metrics := newRecordedMetrics()
	l, _ := limiterOf(model.NewTenantQuotas(model.TenantQuota{FileStreams: 2, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 1 << 30}, nil), metrics)
	ctx := context.Background()
	first, err := l.FileStream(ctx, "acme")
	require.NoError(t, err)
	_, err = l.FileStream(ctx, "acme")
	require.NoError(t, err)

	third := make(chan func(), 1)
	go func() {
		release, err := l.FileStream(ctx, "acme")
		if err == nil {
			third <- release
		}
	}()
	select {
	case <-third:
		t.Fatal("acme's third stream did not wait for a slot")
	case <-time.After(100 * time.Millisecond):
	}

	globex, err := l.FileStream(ctx, "globex")
	require.NoError(t, err, "globex gets a slot of its own at once")
	globex()

	first()
	select {
	case release := <-third:
		release()
	case <-time.After(5 * time.Second):
		t.Fatal("the slot acme gave back did not go to its waiting stream")
	}
	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	assert.Positive(t, metrics.waited["acme "+QuotaFileStreams], "acme's wait is counted")
	assert.Zero(t, metrics.waited["globex "+QuotaFileStreams])
}

// A stream that gives up while it waits takes no slot.
func TestLimiter_AStreamThatGivesUpWhileItWaitsTakesNoSlot(t *testing.T) {
	l, _ := limiterOf(model.NewTenantQuotas(model.TenantQuota{FileStreams: 1, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 1 << 30}, nil), newRecordedMetrics())
	held, err := l.FileStream(context.Background(), "acme")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = l.FileStream(ctx, "acme")
	require.ErrorIs(t, err, context.DeadlineExceeded)

	held()
	again, err := l.FileStream(context.Background(), "acme")
	require.NoError(t, err, "the slot is free once its holder gave it back")
	again()
}

// acme's file bytes and output bytes above its rate wait for the bucket to
// fill again, while globex's, within its own rate, do not wait.
func TestLimiter_BytesAboveATenantsRateWaitWhileAnotherTenantsDoNot(t *testing.T) {
	metrics := newRecordedMetrics()
	l, clock := limiterOf(model.NewTenantQuotas(
		model.TenantQuota{FileStreams: 8, FileBytesPerSecond: 1 << 30, OutputBytesPerSecond: 1 << 30},
		map[string]model.TenantQuota{"acme": {FileStreams: 8, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 64 << 10}}), metrics)
	ctx := context.Background()

	require.NoError(t, l.FileBytes(ctx, "acme", DirectionFetch, 1<<20))
	assert.Empty(t, clock.slept(), "a full second's worth moves at once")
	require.NoError(t, l.FileBytes(ctx, "globex", DirectionFetch, 1<<20))
	assert.Empty(t, clock.slept(), "globex's bytes do not wait for acme's rate")
	require.NoError(t, l.FileBytes(ctx, "acme", DirectionDeliver, 1<<20))
	require.Len(t, clock.slept(), 1, "acme's next megabyte waits")
	assert.Equal(t, time.Second, clock.slept()[0], "until acme's bucket holds a megabyte again")

	require.NoError(t, l.OutputBytes(ctx, "acme", 64<<10))
	require.NoError(t, l.OutputBytes(ctx, "acme", 32<<10))
	require.Len(t, clock.slept(), 2, "acme's output above its rate waits")
	assert.Equal(t, 500*time.Millisecond, clock.slept()[1])

	metrics.mu.Lock()
	defer metrics.mu.Unlock()
	assert.Equal(t, 1<<20, metrics.bytes["acme file fetch"])
	assert.Equal(t, 1<<20, metrics.bytes["acme file deliver"])
	assert.Equal(t, 1<<20, metrics.bytes["globex file fetch"])
	assert.Equal(t, 96<<10, metrics.bytes["acme output"])
	assert.Equal(t, time.Second, metrics.waited["acme "+QuotaFileBytes])
	assert.Equal(t, 500*time.Millisecond, metrics.waited["acme "+QuotaOutputBytes])
	assert.Zero(t, metrics.waited["globex "+QuotaFileBytes])
}

// A piece larger than a second's worth of a tenant's rate moves, a second's
// worth at a time.
func TestLimiter_APieceLargerThanASecondsWorthMovesInTurns(t *testing.T) {
	l, clock := limiterOf(model.NewTenantQuotas(model.TenantQuota{FileStreams: 8, FileBytesPerSecond: 1 << 20, OutputBytesPerSecond: 1 << 20}, nil), newRecordedMetrics())
	require.NoError(t, l.FileBytes(context.Background(), "acme", DirectionFetch, 3<<20))
	assert.Equal(t, []time.Duration{time.Second, time.Second}, clock.slept())
}
