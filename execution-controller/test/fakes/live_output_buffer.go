package fakes

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// FakeLiveOutputBuffer is a ports.LiveOutputBuffer in memory. It keeps each
// attempt's entries with cursors of the Redis form ("0-<n>"), at most
// MaxBytes of printed bytes per attempt (the oldest entries go first), and
// never forgets an attempt. The Redis adapter
// (adapters/redis.LiveOutputBuffer) is held to the same contract
// (portstest.RunLiveOutputBufferContract).
type FakeLiveOutputBuffer struct {
	MaxBytes int

	mu       sync.Mutex
	changed  chan struct{}
	attempts map[uuid.UUID]*fakeOutput
	next     uint64
}

type fakeOutput struct {
	entries []model.OutputEntry
	held    map[string]model.OutputHeld
	started map[string]bool
	bytes   int
}

var _ ports.LiveOutputBuffer = (*FakeLiveOutputBuffer)(nil)

// NewFakeLiveOutputBuffer returns an empty buffer keeping at most maxBytes of
// an attempt's printed bytes.
func NewFakeLiveOutputBuffer(maxBytes int) *FakeLiveOutputBuffer {
	return &FakeLiveOutputBuffer{MaxBytes: maxBytes, changed: make(chan struct{}), attempts: map[uuid.UUID]*fakeOutput{}}
}

func (b *FakeLiveOutputBuffer) output(attempt uuid.UUID) *fakeOutput {
	o := b.attempts[attempt]
	if o == nil {
		o = &fakeOutput{held: map[string]model.OutputHeld{}, started: map[string]bool{}}
		b.attempts[attempt] = o
	}
	return o
}

func (b *FakeLiveOutputBuffer) Held(_ context.Context, attempt uuid.UUID, container string) (model.OutputHeld, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.output(attempt).held[container], nil
}

func (b *FakeLiveOutputBuffer) Append(_ context.Context, attempt uuid.UUID, p model.OutputPiece) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	o := b.output(attempt)
	held := o.held[p.Container]
	switch p.Kind {
	case model.OutputStarted:
		if o.started[p.Container] {
			return nil
		}
		o.started[p.Container] = true
	case model.OutputEnded:
		if held.Ended {
			return nil
		}
		held.Ended = true
	case model.OutputPrinted:
		if p.End() <= held.UpTo {
			return nil
		}
		if p.Offset < held.UpTo {
			p.Data, p.Offset = p.Data[held.UpTo-p.Offset:], held.UpTo
		}
		held.UpTo = p.End()
		p.Data = append([]byte(nil), p.Data...)
		o.bytes += len(p.Data)
	default:
		return fmt.Errorf("unknown output kind %q", p.Kind)
	}
	o.held[p.Container] = held
	b.next++
	o.entries = append(o.entries, model.OutputEntry{Cursor: "0-" + strconv.FormatUint(b.next, 10), OutputPiece: p})
	for o.bytes > b.MaxBytes && len(o.entries) > 0 {
		o.bytes -= len(o.entries[0].Data)
		o.entries = o.entries[1:]
	}
	close(b.changed)
	b.changed = make(chan struct{})
	return nil
}

func (b *FakeLiveOutputBuffer) Running(_ context.Context, attempt uuid.UUID) ([]string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	o := b.output(attempt)
	var out []string
	for c := range o.started {
		if !o.held[c].Ended {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (b *FakeLiveOutputBuffer) Read(ctx context.Context, attempt uuid.UUID, after string, wait time.Duration) ([]model.OutputEntry, error) {
	var seq uint64
	if after != "" {
		ms, s, ok := strings.Cut(after, "-")
		_, msErr := strconv.ParseUint(ms, 10, 64)
		n, seqErr := strconv.ParseUint(s, 10, 64)
		if !ok || msErr != nil || seqErr != nil || strings.Trim(ms+s, "0123456789") != "" {
			return nil, ports.ErrInvalidCursor
		}
		seq = n
	}
	deadline := time.After(wait)
	for {
		b.mu.Lock()
		var out []model.OutputEntry
		for _, e := range b.output(attempt).entries {
			_, s, _ := strings.Cut(e.Cursor, "-")
			if n, _ := strconv.ParseUint(s, 10, 64); n > seq && len(out) < 256 {
				out = append(out, e)
			}
		}
		changed := b.changed
		b.mu.Unlock()
		if len(out) > 0 || wait <= 0 {
			return out, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline:
			return nil, nil
		case <-changed:
		}
	}
}
