// Package spanexport is node telemetry export: it sends the spans of each attempt to
// the address the tenant set, once execution-controller stored the attempt's exit
// record.
//
// The spans wait in a queue in memory, and one goroutine sends them. So a receiver
// that is slow, or away, delays no attempt. When the queue is full, or the receiver
// takes the spans at no try, they are dropped and counted. A worker that stops sends
// what waits, for a few seconds. One that is killed loses it.
package spanexport

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config holds the limits of an Export; a zero field selects its default.
type Config struct {
	// QueueSpans is the most spans that wait at once, beside the ones of the request
	// on its way. Default 10,000. Each attempt has at least two, one for each stage
	// it got to and one more, and one more for each query of its query list.
	QueueSpans int
	// RequestSpans is the most spans of one request. An attempt with more goes in a
	// request of its own. Default 512.
	RequestSpans int
	// SendTimeout is how long one request may take. Default 10 seconds.
	SendTimeout time.Duration
	// After a request that failed the export waits RetryFirst, then twice as long
	// after each further one, up to RetryMost. It gives up on the spans with the first
	// request that fails GiveUpAfter after the first one, or later. Defaults 1 second,
	// 30 seconds and 5 minutes.
	RetryFirst, RetryMost, GiveUpAfter time.Duration
	// A receiver that asks for a longer wait gets it before every next request, up to
	// AskedMost. Default 1 hour.
	AskedMost time.Duration
	// StopWait is how long a worker that stops goes on sending what waits, a wait the
	// receiver asked for included. Default 5 seconds.
	StopWait time.Duration
}

func (c Config) withDefaults() Config {
	number := func(n *int, v int) {
		if *n <= 0 {
			*n = v
		}
	}
	wait := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	number(&c.QueueSpans, 10_000)
	number(&c.RequestSpans, 512)
	wait(&c.SendTimeout, 10*time.Second)
	wait(&c.RetryFirst, time.Second)
	wait(&c.RetryMost, 30*time.Second)
	wait(&c.GiveUpAfter, 5*time.Minute)
	wait(&c.AskedMost, time.Hour)
	wait(&c.StopWait, 5*time.Second)
	return c
}

// warnEvery is how often the log tells of the same trouble at most.
const warnEvery = time.Minute

// Export implements ports.SpanExport; see the package documentation.
type Export struct {
	cfg      Config
	engine   string
	receiver ports.SpanReceiver
	counts   ports.SpanCounts
	logger   *slog.Logger

	// more holds a value when traces came since Run last looked.
	more chan struct{}

	mu sync.Mutex
	// queue are the traces that wait, the oldest first, and queued how many spans
	// they have.
	queue  []telemetryexport.Trace
	queued int
	// ended is true once Run sends nothing more.
	ended bool
	// warned is when the log last told of each trouble.
	warned map[string]time.Time
}

var _ ports.SpanExport = (*Export)(nil)

// New returns an Export of the attempts of an install with this warehouse engine;
// call Run to send them.
func New(cfg Config, engine string, receiver ports.SpanReceiver, counts ports.SpanCounts, logger *slog.Logger) *Export {
	return &Export{cfg: cfg.withDefaults(), engine: engine, receiver: receiver, counts: counts, logger: logger,
		more: make(chan struct{}, 1), warned: map[string]time.Time{}}
}

// Stored implements ports.SpanExport. The spans of an attempt go whole or not at all.
func (e *Export) Stored(task protocol.TaskAttempt, rec attempt.Record, at time.Time) {
	trace := telemetryexport.Of(task, rec, at, e.engine)
	if why, waits := e.enqueue(trace); !waits {
		e.drop(why, len(trace.Spans), nil)
		return
	}
	select {
	case e.more <- struct{}{}:
	default:
	}
}

// enqueue puts trace at the end of the queue, or says why it cannot wait there.
func (e *Export) enqueue(trace telemetryexport.Trace) (why telemetryexport.Drop, waits bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.ended:
		return telemetryexport.DropStopping, false
	case e.queued+len(trace.Spans) > e.cfg.QueueSpans:
		return telemetryexport.DropQueueFull, false
	}
	e.queue, e.queued = append(e.queue, trace), e.queued+len(trace.Spans)
	return "", true
}

// Run sends the traces that wait until ctx ends, and then what still waits, each
// request once, for at most StopWait.
func (e *Export) Run(ctx context.Context) {
	sending, cut := context.WithCancel(context.WithoutCancel(ctx))
	defer cut()
	defer context.AfterFunc(ctx, func() { time.AfterFunc(e.cfg.StopWait, cut) })()
	for {
		stopping := ctx.Err() != nil
		traces, spans := e.next(stopping)
		switch {
		case spans > 0:
			e.deliver(ctx, sending, traces, spans)
		case stopping:
			return
		default:
			select {
			case <-e.more:
			case <-ctx.Done():
			}
		}
	}
}

// next takes the traces of the next request out of the queue, and says how many spans
// they have: none when nothing waits. Once nothing waits while the worker is stopping,
// the export has ended.
func (e *Export) next(stopping bool) (traces []telemetryexport.Trace, spans int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ended = stopping && len(e.queue) == 0
	n := 0
	for ; n < len(e.queue); n++ {
		more := len(e.queue[n].Spans)
		if n > 0 && spans+more > e.cfg.RequestSpans {
			break
		}
		spans += more
	}
	traces = slices.Clone(e.queue[:n])
	e.queue, e.queued = slices.Delete(e.queue, 0, n), e.queued-spans
	return traces, spans
}

// deliver sends traces, again and again, until the receiver takes or refuses them, a
// try fails once GiveUpAfter has passed, or one fails while the worker stops, which is
// when ctx has ended. Each try ends with sending. It returns no sooner than the
// receiver asked for the next request, unless sending ends first.
func (e *Export) deliver(ctx, sending context.Context, traces []telemetryexport.Trace, spans int) {
	giveUpAt, wait := time.Now().Add(e.cfg.GiveUpAfter), e.cfg.RetryFirst
	for {
		refused, err := e.send(sending, traces)
		switch {
		case err == nil:
			e.counts.SpansSent(spans - refused)
			if refused > 0 {
				e.drop(telemetryexport.DropRefused, refused, nil)
			}
			return
		case errors.Is(err, ports.ErrSpansRefused):
			e.drop(telemetryexport.DropRefused, spans, err)
			return
		}
		pause, cut := min(wait, time.Until(giveUpAt)), ctx.Done()
		dropped := true
		switch {
		case ctx.Err() != nil:
			e.drop(telemetryexport.DropStopping, spans, err)
			pause = 0
		case pause <= 0:
			e.drop(telemetryexport.DropGaveUp, spans, err)
		default:
			e.warn("retry", "Sending node telemetry to the tenant's address failed; trying again", "error", err)
			dropped = false
		}
		if later := (*ports.SendLaterError)(nil); errors.As(err, &later) {
			pause, cut = max(pause, min(later.After, e.cfg.AskedMost)), sending.Done()
		}
		select {
		case <-time.After(pause):
		case <-cut:
		}
		if dropped {
			return
		}
		wait = min(2*wait, e.cfg.RetryMost)
	}
}

func (e *Export) send(ctx context.Context, traces []telemetryexport.Trace) (refused int, err error) {
	ctx, cancel := context.WithTimeout(ctx, e.cfg.SendTimeout)
	defer cancel()
	return e.receiver.Send(ctx, traces)
}

// drop counts spans that never get to the receiver, and tells of it in the log. err
// is nil when there is nothing more to say than why.
func (e *Export) drop(why telemetryexport.Drop, spans int, err error) {
	e.counts.SpansDropped(why, spans)
	args := []any{"reason", string(why), "spans", spans}
	if err != nil {
		args = append(args, "error", err)
	}
	e.warn(string(why), "Node telemetry was not exported", args...)
}

// warn writes msg in the log, unless it told of the same trouble less than warnEvery
// ago. The counts tell of every drop.
func (e *Export) warn(trouble, msg string, args ...any) {
	now := time.Now()
	e.mu.Lock()
	last, told := e.warned[trouble]
	tell := !told || now.Sub(last) >= warnEvery
	if tell {
		e.warned[trouble] = now
	}
	e.mu.Unlock()
	if tell {
		e.logger.Warn(msg, args...)
	}
}
