package fakes

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeLogReadRelay is the relay in memory, for one process; it holds a
// writer back while the reader lags with no bound (ports.LogReadStall is the
// Redis relay's alone); its real
// counterpart is the Redis relay (adapters/redis.LogReadRelay), which runs
// the same contract against the Redis of the local stack.
type FakeLogReadRelay struct {
	mu        sync.Mutex
	changed   *sync.Cond
	listeners map[int]func(workerconn.LogRead)
	next      int
	reads     map[string][]workerconn.LogPiece
	closed    map[string]bool
	cursor    int
}

var _ ports.LogReadRelay = (*FakeLogReadRelay)(nil)

// NewFakeLogReadRelay returns an empty relay.
func NewFakeLogReadRelay() *FakeLogReadRelay {
	f := &FakeLogReadRelay{listeners: map[int]func(workerconn.LogRead){}, reads: map[string][]workerconn.LogPiece{},
		closed: map[string]bool{}}
	f.changed = sync.NewCond(&f.mu)
	return f
}

// Ask implements ports.LogReadRelay.
func (f *FakeLogReadRelay) Ask(_ context.Context, r workerconn.LogRead) error {
	f.mu.Lock()
	takers := make([]func(workerconn.LogRead), 0, len(f.listeners))
	for _, take := range f.listeners {
		takers = append(takers, take)
	}
	f.mu.Unlock()
	for _, take := range takers {
		take(r)
	}
	return nil
}

// Requests implements ports.LogReadRelay.
func (f *FakeLogReadRelay) Requests(ctx context.Context, take func(workerconn.LogRead)) error {
	f.mu.Lock()
	id := f.next
	f.next++
	f.listeners[id] = take
	f.mu.Unlock()
	<-ctx.Done()
	f.mu.Lock()
	delete(f.listeners, id)
	f.mu.Unlock()
	return ctx.Err()
}

// waitFor waits until ok holds or ctx ends; the caller holds f.mu.
func (f *FakeLogReadRelay) waitFor(ctx context.Context, ok func() bool) error {
	stop := context.AfterFunc(ctx, func() {
		f.mu.Lock()
		f.changed.Broadcast()
		f.mu.Unlock()
	})
	defer stop()
	for !ok() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		f.changed.Wait()
	}
	return nil
}

// Write implements ports.LogReadRelay.
func (f *FakeLogReadRelay) Write(ctx context.Context, request string, piece workerconn.LogPiece) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.waitFor(ctx, func() bool { return f.closed[request] || len(f.reads[request]) < ports.LogReadWindow }); err != nil {
		return err
	}
	if f.closed[request] {
		return ports.ErrLogReadClosed
	}
	f.cursor++
	piece.Cursor = fmt.Sprintf("%d-0", f.cursor)
	piece.Data = append([]byte(nil), piece.Data...)
	f.reads[request] = append(f.reads[request], piece)
	f.changed.Broadcast()
	return nil
}

// Read implements ports.LogReadRelay. The pieces it holds are those not read
// yet, so after names no more than where the reader stands.
func (f *FakeLogReadRelay) Read(ctx context.Context, request, _ string, wait time.Duration) ([]workerconn.LogPiece, error) {
	wctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.waitFor(wctx, func() bool { return len(f.reads[request]) > 0 })
	got := f.reads[request]
	if len(got) > ports.LogReadWindow {
		got = got[:ports.LogReadWindow]
	}
	f.reads[request] = f.reads[request][len(got):]
	f.changed.Broadcast()
	return got, ctx.Err()
}

// Close implements ports.LogReadRelay.
func (f *FakeLogReadRelay) Close(_ context.Context, request string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.reads, request)
	f.closed[request] = true
	f.changed.Broadcast()
	return nil
}
