package liveoutput_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/liveoutput"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
)

var worker = workerconn.Identity{TenantID: "acme", WorkerID: "w1"}

type rig struct {
	buffer   *fakes.FakeLiveOutputBuffer
	numbers  *fakes.FakeLiveNumbersStore
	attempts *fakes.FakeAttemptWatchReader
	svc      *liveoutput.Service
	taskID   uuid.UUID
	attempt  model.WatchedAttempt
}

func newRig(t *testing.T) rig {
	t.Helper()
	r := rig{buffer: fakes.NewFakeLiveOutputBuffer(1 << 20), numbers: fakes.NewFakeLiveNumbersStore(), attempts: fakes.NewFakeAttemptWatchReader(), taskID: uuid.New()}
	r.attempt = model.WatchedAttempt{ID: uuid.New(), TenantID: worker.TenantID, WorkerID: worker.WorkerID, WorkerUp: true,
		Status: pkgmodel.AttemptStatusQueued}
	r.attempts.Put(t, r.taskID, 0, r.attempt)
	r.svc = liveoutput.New(liveoutput.Config{Poll: 20 * time.Millisecond, ReadWait: 10 * time.Millisecond, Drain: 200 * time.Millisecond},
		r.buffer, r.numbers, r.attempts, slog.New(slog.DiscardHandler))
	return r
}

func (r rig) printed(offset uint64, data string) model.OutputPiece {
	return model.OutputPiece{Container: "dbt-job", Kind: model.OutputPrinted, Offset: offset, Data: []byte(data)}
}

// A worker opens the output of its own attempt's container: the buffer takes
// the container's start, and the answer says what it holds already.
func TestAWorkerOpensTheOutputOfItsOwnAttempt(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	at := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	held, refused, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", at)
	require.NoError(t, err)
	assert.Empty(t, refused)
	assert.Equal(t, model.OutputHeld{}, held)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(0, "one\n")))

	held, _, err = r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", at)
	require.NoError(t, err)
	assert.Equal(t, model.OutputHeld{UpTo: 4}, held, "a second call goes on from what the buffer holds")
	entries, err := r.buffer.Read(ctx, r.attempt.ID, "", 0)
	require.NoError(t, err)
	require.Len(t, entries, 2, "one start, one chunk")
	assert.Equal(t, model.OutputStarted, entries[0].Kind)
	assert.True(t, entries[0].At.Equal(at))
}

// A worker cannot send output for an attempt that is not its own, of another
// worker or tenant, or for one execution-controller does not hold: the buffer
// takes nothing.
func TestOutputForAnotherWorkersAttemptIsRefused(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	for name, c := range map[string]struct {
		worker  workerconn.Identity
		attempt uuid.UUID
	}{
		"another worker":  {workerconn.Identity{TenantID: "acme", WorkerID: "w2"}, r.attempt.ID},
		"another tenant":  {workerconn.Identity{TenantID: "other", WorkerID: "w1"}, r.attempt.ID},
		"no such attempt": {worker, uuid.New()},
	} {
		t.Run(name, func(t *testing.T) {
			_, refused, err := r.svc.Open(ctx, c.worker, c.attempt, "dbt-job", time.Now())
			require.NoError(t, err)
			assert.Contains(t, refused, "is not an attempt of worker "+c.worker.WorkerID)
			entries, err := r.buffer.Read(ctx, c.attempt, "", 0)
			require.NoError(t, err)
			assert.Empty(t, entries)
		})
	}
}

// A container name that is empty or too long, and a chunk over the protocol's
// size, are refused.
func TestMalformedOutputIsRefused(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, refused, err := r.svc.Open(ctx, worker, r.attempt.ID, "", time.Now())
	require.NoError(t, err)
	assert.NotEmpty(t, refused)
	_, refused, err = r.svc.Open(ctx, worker, r.attempt.ID, string(make([]byte, 254)), time.Now())
	require.NoError(t, err)
	assert.NotEmpty(t, refused)
	err = r.svc.Take(ctx, r.attempt.ID, r.printed(0, string(make([]byte, workerprotocol.OutputChunkBytes+1))))
	assert.ErrorIs(t, err, liveoutput.ErrMalformed)
}

// watcher runs a watch in the background and keeps every event it sends.
type watcher struct {
	mu     sync.Mutex
	events []model.WatchEvent
	done   chan error
}

func watch(t *testing.T, r rig, after string) *watcher {
	t.Helper()
	w := &watcher{done: make(chan error, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		w.done <- r.svc.Watch(ctx, r.taskID, 0, after, func(e model.WatchEvent) error {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.events = append(w.events, e)
			return nil
		})
	}()
	return w
}

func (w *watcher) seen() []model.WatchEvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]model.WatchEvent(nil), w.events...)
}

func (w *watcher) printed() string {
	var out string
	for _, e := range w.seen() {
		if e.Entry != nil && e.Entry.Kind == model.OutputPrinted {
			out += string(e.Entry.Data)
		}
	}
	return out
}

func (w *watcher) count(match func(model.WatchEvent) bool) int {
	n := 0
	for _, e := range w.seen() {
		if match(e) {
			n++
		}
	}
	return n
}

const wait = 5 * time.Second

// A watch sends what the buffer holds, then each new entry as it comes, and
// the worker's acceptance once.
func TestAWatchSendsTheBufferThenEachNewEntry(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, _, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", time.Now())
	require.NoError(t, err)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(0, "one\n")))
	w := watch(t, r, "")
	require.Eventually(t, func() bool { return w.printed() == "one\n" }, wait, time.Millisecond)

	accepted := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	r.attempt.AcceptedAt = &accepted
	r.attempts.Set(r.attempt)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(4, "two\n")))
	require.Eventually(t, func() bool { return w.printed() == "one\ntwo\n" }, wait, time.Millisecond)
	require.Eventually(t, func() bool { return w.count(func(e model.WatchEvent) bool { return e.Accepted != nil }) == 1 }, wait, time.Millisecond)
	time.Sleep(100 * time.Millisecond)
	assert.Equal(t, 1, w.count(func(e model.WatchEvent) bool { return e.Accepted != nil }), "sent once")
}

// A watch that passes the cursor of the last entry it received gets only the
// entries after it.
func TestAWatchFromACursorNeitherMissesNorRepeats(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(0, "one\n")))
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(4, "two\n")))
	entries, err := r.buffer.Read(ctx, r.attempt.ID, "", 0)
	require.NoError(t, err)
	w := watch(t, r, entries[0].Cursor)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(8, "three\n")))
	require.Eventually(t, func() bool { return w.printed() == "two\nthree\n" }, wait, time.Millisecond)
}

// A watch says when the worker's connection goes down and comes back, once
// per change.
func TestAWatchSaysWhenTheWorkersConnectionChanges(t *testing.T) {
	r := newRig(t)
	w := watch(t, r, "")
	connections := func() []model.WorkerConnectionState {
		var out []model.WorkerConnectionState
		for _, e := range w.seen() {
			if e.Connection != nil {
				out = append(out, *e.Connection)
			}
		}
		return out
	}
	require.Eventually(t, func() bool { return len(connections()) == 1 }, wait, time.Millisecond)
	assert.True(t, connections()[0].Up)

	down := time.Date(2026, 12, 15, 10, 5, 0, 0, time.UTC)
	r.attempt.WorkerUp, r.attempt.WorkerDownSince = false, &down
	r.attempts.Set(r.attempt)
	require.Eventually(t, func() bool { return len(connections()) == 2 }, wait, time.Millisecond)
	assert.Equal(t, model.WorkerConnectionState{WorkerID: "w1", DownSince: &down}, connections()[1])

	r.attempt.WorkerUp, r.attempt.WorkerDownSince = true, nil
	r.attempts.Set(r.attempt)
	require.Eventually(t, func() bool { return len(connections()) == 3 }, wait, time.Millisecond)
	assert.True(t, connections()[2].Up)
	time.Sleep(100 * time.Millisecond)
	assert.Len(t, connections(), 3, "no change, no event")
}

// Once the attempt ended, a watch sends what is left of its output, then
// the attempt's status, and ends: at once when every container that started
// ended, after the drain time otherwise.
func TestAWatchEndsWithTheAttemptsStatus(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, _, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", time.Now())
	require.NoError(t, err)
	w := watch(t, r, "")
	require.Eventually(t, func() bool { return len(w.seen()) >= 2 }, wait, time.Millisecond)

	r.attempt.Status = pkgmodel.AttemptStatusFailed
	r.attempts.Set(r.attempt)
	time.Sleep(60 * time.Millisecond)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(0, "Database Error\n")))
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded, ExitCode: 1}))
	select {
	case err := <-w.done:
		require.NoError(t, err)
	case <-time.After(wait):
		t.Fatal("the watch did not end")
	}
	events := w.seen()
	assert.Equal(t, "Database Error\n", w.printed(), "the output the attempt printed last is sent before its end")
	last := events[len(events)-1]
	assert.Equal(t, pkgmodel.AttemptStatusFailed, last.Ended)
}

// A watch that starts from a cursor after the attempt ended still waits for
// the end of a container that started before the cursor, which the buffer
// says is running, and sends it before the attempt's end.
func TestAResumedWatchWaitsForTheEndOfAContainerStartedBeforeItsCursor(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, _, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", time.Now())
	require.NoError(t, err)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, r.printed(0, "one\n")))
	entries, err := r.buffer.Read(ctx, r.attempt.ID, "", 0)
	require.NoError(t, err)
	r.attempt.Status = pkgmodel.AttemptStatusSucceeded
	r.attempts.Set(r.attempt)

	w := watch(t, r, entries[len(entries)-1].Cursor)
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, r.svc.Take(ctx, r.attempt.ID, model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded}))
	select {
	case err := <-w.done:
		require.NoError(t, err)
	case <-time.After(wait):
		t.Fatal("the watch did not end")
	}
	events := w.seen()
	require.GreaterOrEqual(t, len(events), 2)
	assert.Equal(t, model.OutputEnded, events[len(events)-2].Entry.Kind, "the container's end, before the attempt's")
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, events[len(events)-1].Ended)
}

// lateBuffer is the contract-held fake buffer, whose Running first runs
// arrive: the worker's last pieces landing between the watch's last read
// and its question which containers run.
type lateBuffer struct {
	*fakes.FakeLiveOutputBuffer
	once   sync.Once
	arrive func()
}

func (b *lateBuffer) Running(ctx context.Context, attempt uuid.UUID) ([]string, error) {
	b.once.Do(b.arrive)
	return b.FakeLiveOutputBuffer.Running(ctx, attempt)
}

// The last pieces that land after the watch's last read and before it asks
// which containers run are still sent, before the attempt's end.
func TestAWatchSendsThePiecesThatLandJustBeforeItEnds(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, _, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", time.Now())
	require.NoError(t, err)
	r.attempt.Status = pkgmodel.AttemptStatusSucceeded
	r.attempts.Set(r.attempt)
	late := &lateBuffer{FakeLiveOutputBuffer: r.buffer, arrive: func() {
		for i := range 300 {
			_ = r.buffer.Append(ctx, r.attempt.ID, r.printed(uint64(i), "x"))
		}
		_ = r.buffer.Append(ctx, r.attempt.ID, r.printed(300, "last line\n"))
		_ = r.buffer.Append(ctx, r.attempt.ID, model.OutputPiece{Container: "dbt-job", Kind: model.OutputEnded})
	}}
	r.svc = liveoutput.New(liveoutput.Config{Poll: 20 * time.Millisecond, ReadWait: 10 * time.Millisecond, Drain: 200 * time.Millisecond},
		late, r.numbers, r.attempts, slog.New(slog.DiscardHandler))
	w := watch(t, r, "")
	select {
	case err := <-w.done:
		require.NoError(t, err)
	case <-time.After(wait):
		t.Fatal("the watch did not end")
	}
	assert.Equal(t, strings.Repeat("x", 300)+"last line\n", w.printed(), "more pieces than one read returns")
	events := w.seen()
	assert.Equal(t, model.OutputEnded, events[len(events)-2].Entry.Kind)
	assert.Equal(t, pkgmodel.AttemptStatusSucceeded, events[len(events)-1].Ended)
}

// afterRunningBuffer is the contract-held fake buffer, where arrive runs once,
// at the first read after a Running answered: pieces that land between the
// watch's question which containers run and its last read.
type afterRunningBuffer struct {
	*fakes.FakeLiveOutputBuffer
	mu     sync.Mutex
	asked  bool
	once   sync.Once
	arrive func()
}

func (b *afterRunningBuffer) Running(ctx context.Context, attempt uuid.UUID) ([]string, error) {
	b.mu.Lock()
	b.asked = true
	b.mu.Unlock()
	return b.FakeLiveOutputBuffer.Running(ctx, attempt)
}

func (b *afterRunningBuffer) Read(ctx context.Context, attempt uuid.UUID, after string, wait time.Duration) ([]model.OutputEntry, error) {
	b.mu.Lock()
	asked := b.asked
	b.mu.Unlock()
	if asked {
		b.once.Do(b.arrive)
	}
	return b.FakeLiveOutputBuffer.Read(ctx, attempt, after, wait)
}

// A container whose start lands after the watch learned no container runs
// (a worker that opens its Output call late) is waited for: its end is sent
// before the attempt's.
func TestAWatchWaitsForAContainerThatStartsWhileItEnds(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	r.attempt.Status = pkgmodel.AttemptStatusFailed
	r.attempts.Set(r.attempt)
	late := &afterRunningBuffer{FakeLiveOutputBuffer: r.buffer, arrive: func() {
		_ = r.buffer.Append(ctx, r.attempt.ID, model.OutputPiece{Container: "compile", Kind: model.OutputStarted})
		go func() {
			time.Sleep(50 * time.Millisecond)
			_ = r.buffer.Append(ctx, r.attempt.ID, model.OutputPiece{Container: "compile", Kind: model.OutputEnded, ExitCode: 2})
		}()
	}}
	r.svc = liveoutput.New(liveoutput.Config{Poll: 20 * time.Millisecond, ReadWait: 10 * time.Millisecond, Drain: time.Second},
		late, r.numbers, r.attempts, slog.New(slog.DiscardHandler))
	w := watch(t, r, "")
	select {
	case err := <-w.done:
		require.NoError(t, err)
	case <-time.After(wait):
		t.Fatal("the watch did not end")
	}
	events := w.seen()
	require.GreaterOrEqual(t, len(events), 2)
	assert.Equal(t, model.OutputEnded, events[len(events)-2].Entry.Kind, "the late container's end, before the attempt's")
	assert.Equal(t, pkgmodel.AttemptStatusFailed, events[len(events)-1].Ended)
}

// An attempt whose container never sends its end still ends the watch once
// the drain time passed.
func TestAWatchEndsAfterTheDrainTime(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	_, _, err := r.svc.Open(ctx, worker, r.attempt.ID, "dbt-job", time.Now())
	require.NoError(t, err)
	r.attempt.Status = pkgmodel.AttemptStatusStopped
	r.attempts.Set(r.attempt)
	began := time.Now()
	w := watch(t, r, "")
	select {
	case err := <-w.done:
		require.NoError(t, err)
	case <-time.After(wait):
		t.Fatal("the watch did not end")
	}
	assert.GreaterOrEqual(t, time.Since(began), 150*time.Millisecond, "it waited for the drain time")
	events := w.seen()
	assert.Equal(t, pkgmodel.AttemptStatusStopped, events[len(events)-1].Ended)
}

// A watch of an attempt execution-controller holds no production attempt
// for, or from a cursor of no entry's form, fails at once.
func TestAWatchOfNoAttemptFails(t *testing.T) {
	r := newRig(t)
	err := r.svc.Watch(context.Background(), uuid.New(), 0, "", func(model.WatchEvent) error { return nil })
	assert.ErrorIs(t, err, liveoutput.ErrAttemptNotFound)
	err = r.svc.Watch(context.Background(), r.taskID, 0, "nope", func(model.WatchEvent) error { return nil })
	assert.ErrorIs(t, err, liveoutput.ErrMalformed)
}

// A watch whose caller stops taking events ends with the caller's error.
func TestAWatchEndsWhenTheCallerGoes(t *testing.T) {
	r := newRig(t)
	gone := errors.New("the viewer left")
	err := r.svc.Watch(context.Background(), r.taskID, 0, "", func(model.WatchEvent) error { return gone })
	assert.ErrorIs(t, err, gone)
	assert.NotErrorIs(t, err, io.EOF)
}
