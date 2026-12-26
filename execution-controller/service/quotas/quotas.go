// Package quotas holds each tenant to its quota on the worker port of one
// execution-controller instance: how many file streams its worker may hold
// open, how many bytes a second its files may move, and how many its containers'
// live output and its attempts' live numbers may move together. A tenant over
// its quota waits, so its own worker's streams slow down and every other
// tenant's keep their pace.
package quotas

import (
	"context"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// The kinds of quota a tenant waits on, as QuotaMetrics.Waited names them.
const (
	QuotaFileStreams = "file_streams"
	QuotaFileBytes   = "file_bytes"
	QuotaOutputBytes = "output_bytes"
)

// The directions a file moves in, as QuotaMetrics.FileBytes names them: a
// worker's Fetch takes a file from execution-controller, its Deliver gives
// one to it.
const (
	DirectionFetch   = "fetch"
	DirectionDeliver = "deliver"
)

// Limiter holds each tenant to its quota. It keeps the state of a tenant from
// the tenant's first stream on.
type Limiter struct {
	quotas  model.TenantQuotas
	metrics ports.QuotaMetrics
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error

	mu      sync.Mutex
	tenants map[string]*tenantLimits
}

// tenantLimits is one tenant's quota as it is spent: a place in streams for
// each file stream it holds, and a token bucket each for its file bytes and its output
// bytes, each holding a second's worth of the tenant's rate.
type tenantLimits struct {
	streams chan struct{}
	files   *rate.Limiter
	output  *rate.Limiter
}

// New returns the Limiter that holds each tenant to its quota in quotas, and
// counts what passes and what waits in metrics.
func New(quotas model.TenantQuotas, metrics ports.QuotaMetrics) *Limiter {
	return &Limiter{quotas: quotas, metrics: metrics, now: time.Now, sleep: sleepFor, tenants: map[string]*tenantLimits{}}
}

// sleepFor waits d, or until ctx ends.
func sleepFor(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// of returns tenant's limits, made from its quota the first time.
func (l *Limiter) of(tenant string) *tenantLimits {
	l.mu.Lock()
	defer l.mu.Unlock()
	if t, ok := l.tenants[tenant]; ok {
		return t
	}
	q := l.quotas.Of(tenant)
	t := &tenantLimits{
		streams: make(chan struct{}, q.FileStreams),
		files:   bucket(q.FileBytesPerSecond),
		output:  bucket(q.OutputBytesPerSecond),
	}
	l.tenants[tenant] = t
	return t
}

// bucket is a token bucket of perSecond bytes a second that holds a second's
// worth.
func bucket(perSecond int) *rate.Limiter {
	return rate.NewLimiter(rate.Limit(perSecond), perSecond)
}

// FileStream takes one of tenant's file streams, waiting while the tenant
// holds every one, until ctx ends; release gives it back. A stream that gave
// up while it waited took none.
func (l *Limiter) FileStream(ctx context.Context, tenant string) (release func(), err error) {
	t := l.of(tenant)
	select {
	case t.streams <- struct{}{}:
		return func() { <-t.streams }, nil
	default:
	}
	start := time.Now()
	defer func() { l.metrics.Waited(tenant, QuotaFileStreams, time.Since(start)) }()
	select {
	case t.streams <- struct{}{}:
		return func() { <-t.streams }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// FileBytes waits until tenant's file rate lets n more bytes of a file move
// in direction (DirectionFetch or DirectionDeliver), or until ctx ends, and
// counts them.
func (l *Limiter) FileBytes(ctx context.Context, tenant, direction string, n int) error {
	if err := l.take(ctx, tenant, QuotaFileBytes, l.of(tenant).files, n); err != nil {
		return err
	}
	l.metrics.FileBytes(tenant, direction, n)
	return nil
}

// OutputBytes waits until tenant's output rate lets n more bytes of its
// containers' live output, or of its attempts' live numbers, move, or until ctx
// ends, and counts them.
func (l *Limiter) OutputBytes(ctx context.Context, tenant string, n int) error {
	if err := l.take(ctx, tenant, QuotaOutputBytes, l.of(tenant).output, n); err != nil {
		return err
	}
	l.metrics.OutputBytes(tenant, n)
	return nil
}

// take spends n tokens of b, a second's worth at a time, sleeping as long as
// b needs to hold each, and counts the time each sleep lasted as a wait of
// quota, a sleep its context cut short included.
func (l *Limiter) take(ctx context.Context, tenant, quota string, b *rate.Limiter, n int) error {
	for n > 0 {
		piece := min(n, b.Burst())
		now := l.now()
		r := b.ReserveN(now, piece)
		if delay := r.DelayFrom(now); delay > 0 {
			err := l.sleep(ctx, delay)
			woke := l.now()
			l.metrics.Waited(tenant, quota, woke.Sub(now))
			if err != nil {
				r.CancelAt(woke)
				return err
			}
		}
		n -= piece
	}
	return nil
}
