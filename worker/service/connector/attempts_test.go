package connector_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingAttempts records what the connector hands the worker's attempts,
// and sends what the test queues on out.
type recordingAttempts struct {
	mu       sync.Mutex
	done     uint64
	welcomed []uint64
	taken    []protocol.Intent
	stored   []protocol.ExitStored
	out      chan protocol.Outgoing
	// snap is the snapshot the attempts hand the connector after each Welcome.
	snap []protocol.Outgoing
	// onSnapshot and onTake, when set, run as the connector asks for the
	// snapshot and as it hands over an intent.
	onSnapshot func()
	onTake     func()
}

func (a *recordingAttempts) DoneUpTo() uint64 { a.mu.Lock(); defer a.mu.Unlock(); return a.done }
func (a *recordingAttempts) Welcomed(saved uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.welcomed = append(a.welcomed, saved)
}
func (a *recordingAttempts) Take(_ context.Context, in protocol.Intent) error {
	if a.onTake != nil {
		a.onTake()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.taken = append(a.taken, in)
	return nil
}
func (a *recordingAttempts) Stored(es protocol.ExitStored) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stored = append(a.stored, es)
}
func (a *recordingAttempts) Out() <-chan protocol.Outgoing { return a.out }
func (a *recordingAttempts) Snapshot() []protocol.Outgoing {
	if a.onSnapshot != nil {
		a.onSnapshot()
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.snap
}

func (a *recordingAttempts) seen() ([]uint64, []protocol.Intent, []protocol.ExitStored) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]uint64(nil), a.welcomed...), append([]protocol.Intent(nil), a.taken...), append([]protocol.ExitStored(nil), a.stored...)
}

// recvProgress skips other messages until a progress arrives.
func recvProgress(t *testing.T, s *fakeStream) protocol.Progress {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-s.sent:
			if m.Progress != nil {
				return *m.Progress
			}
		case <-deadline:
			t.Fatal("no progress")
		}
	}
}

// recvExit skips other messages until an exit record arrives.
func recvExit(t *testing.T, s *fakeStream) protocol.Exit {
	t.Helper()
	for {
		select {
		case m := <-s.sent:
			if m.Exit != nil {
				return *m.Exit
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no exit record")
		}
	}
}

// The connector says the attempts' "done up to" in Hello, hands them the
// saved one from Welcome, every Run intent at a current epoch and every
// ExitStored, and sends what they hand it.
func TestTheConnectorCarriesTheAttemptsMessages(t *testing.T) {
	att := &recordingAttempts{done: 6, out: make(chan protocol.Outgoing, 4)}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 4, DoneUpTo: 5})
	h.carrier.streams <- s
	run(t, h)

	assert.Equal(t, uint64(6), recvHello(t, s).DoneUpTo)
	run7 := protocol.Intent{Number: 7, Epoch: 4, Run: &protocol.Run{Attempt: "a-7"}}
	s.incoming <- protocol.Incoming{Intent: &run7}
	s.incoming <- protocol.Incoming{ExitStored: &protocol.ExitStored{Attempt: "a-6", Digest: "sha256:6"}}
	att.out <- protocol.Outgoing{Exit: &protocol.Exit{Record: attempt.Record{Attempt: "a-7", Ending: pkgmodel.WorkerEndingNone}}}

	assert.Equal(t, "a-7", recvExit(t, s).Attempt)
	require.Eventually(t, func() bool {
		welcomed, taken, stored := att.seen()
		return len(welcomed) == 1 && len(taken) == 1 && len(stored) == 1
	}, 5*time.Second, 10*time.Millisecond)
	welcomed, taken, stored := att.seen()
	assert.Equal(t, []uint64{5}, welcomed)
	assert.Equal(t, uint64(7), taken[0].Number)
	assert.Equal(t, "a-7", taken[0].Run.Attempt)
	assert.Equal(t, "sha256:6", stored[0].Digest)
}

// A log is delivered on the open connection; with none open, the delivery
// fails, to be tried again.
func TestTheConnectorDeliversALogOnItsConnection(t *testing.T) {
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4)}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	_, _, err := h.conn.DeliverLog(context.Background(), "a-1", strings.NewReader("log"))
	assert.Error(t, err, "no connection is open")

	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	require.Eventually(t, func() bool {
		location, _, err := h.conn.DeliverLog(context.Background(), "a-1", strings.NewReader("Running with dbt"))
		return err == nil && location == "logs/a-1.log"
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, "Running with dbt", s.delivered("a-1"))
}

// A container's output goes on an Output call of the open connection; with
// none open, opening the call fails, to be tried again.
func TestTheConnectorOpensOutputCallsOnItsConnection(t *testing.T) {
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4)}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	_, _, err := h.conn.OpenOutput(context.Background(), "a-1", "dbt-job", time.Now())
	assert.Error(t, err, "no connection is open")

	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	var call ports.OutputCall
	require.Eventually(t, func() bool {
		call, _, err = h.conn.OpenOutput(context.Background(), "a-1", "dbt-job", time.Now())
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, call.Send(0, []byte("Running with dbt")))
	assert.Equal(t, "Running with dbt", s.delivered("a-1/dbt-job"))
}

// The live numbers of an attempt go on a Numbers call of the open connection; with
// none open, opening the call fails, to be tried again.
func TestTheConnectorOpensNumbersCallsOnItsConnection(t *testing.T) {
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4)}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	_, _, err := h.conn.OpenNumbers(context.Background(), "a-1")
	assert.Error(t, err, "no connection is open")

	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	var call ports.NumbersCall
	require.Eventually(t, func() bool {
		call, _, err = h.conn.OpenNumbers(context.Background(), "a-1")
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
	require.NoError(t, call.Send(pkgmodel.LiveNumbers{Stage: pkgmodel.AttemptStageRuntimeWork}))
	assert.Equal(t, "runtime_work", s.delivered("a-1/numbers"))
}

// The first messages the worker sends after Welcome are its snapshot, ending
// in SnapshotDone, ahead of the heartbeat and of everything its attempts had
// queued meanwhile.
func TestTheSnapshotIsTheFirstThingSentAfterWelcome(t *testing.T) {
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4)}
	att.snap = []protocol.Outgoing{
		{Progress: &protocol.Progress{Attempt: "a-1", AcceptedIntent: 4, Snapshot: true}},
		{Exit: &protocol.Exit{Record: attempt.Record{Attempt: "a-1", Ending: pkgmodel.WorkerEndingNone}}},
		{SnapshotDone: &protocol.SnapshotDone{}},
	}
	att.out <- protocol.Outgoing{Progress: &protocol.Progress{Attempt: "a-2", AcceptedIntent: 5}}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 4, DoneUpTo: 5})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	next := func() protocol.Outgoing {
		select {
		case m := <-s.sent:
			return m
		case <-time.After(5 * time.Second):
			t.Fatal("the worker sent nothing")
			return protocol.Outgoing{}
		}
	}
	first := next()
	require.NotNil(t, first.Progress)
	assert.True(t, first.Progress.Snapshot)
	assert.Equal(t, "a-1", first.Progress.Attempt)
	require.NotNil(t, next().Exit)
	require.NotNil(t, next().SnapshotDone)
	after := next()
	require.NotNil(t, after.Progress, "what the attempts queued meanwhile goes after the snapshot")
	assert.Equal(t, "a-2", after.Progress.Attempt)
}

// A snapshot of more messages than the send queue holds is sent whole, in
// order: it is not dropped like a message that finds the queue full.
func TestASnapshotLargerThanTheSendQueueIsSentWhole(t *testing.T) {
	const attempts = 300
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4)}
	for i := 0; i < attempts; i++ {
		att.snap = append(att.snap, protocol.Outgoing{Progress: &protocol.Progress{Attempt: fmt.Sprintf("a-%03d", i), Snapshot: true}})
	}
	att.snap = append(att.snap, protocol.Outgoing{SnapshotDone: &protocol.SnapshotDone{}})
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	for i := 0; i < attempts; i++ {
		select {
		case m := <-s.sent:
			require.NotNil(t, m.Progress, "message %d", i)
			assert.Equal(t, fmt.Sprintf("a-%03d", i), m.Progress.Attempt)
		case <-time.After(5 * time.Second):
			t.Fatalf("the snapshot stopped after %d of %d attempts", i, attempts)
		}
	}
	select {
	case m := <-s.sent:
		assert.NotNil(t, m.SnapshotDone)
	case <-time.After(5 * time.Second):
		t.Fatal("the snapshot never ended")
	}
}

// While execution-controller reads slowly, what the attempts tell waits in
// their own queue, which is the one that knows what found it full and tells it
// again: the connector takes a message only to send it next, and loses none.
// Here execution-controller reads nothing for 100 ms, in which the attempts
// tell more than the connector could hold.
func TestNothingTheAttemptsTellIsLostWhileExecutionControllerReadsSlowly(t *testing.T) {
	const messages = 300
	att := &recordingAttempts{out: make(chan protocol.Outgoing, messages), snap: []protocol.Outgoing{{SnapshotDone: &protocol.SnapshotDone{}}}}
	h := newHarnessLogging(t, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)),
		connector.WithAttempts(att))
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	s.holdSnapshotEnd = make(chan struct{})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	for i := range messages {
		att.out <- protocol.Outgoing{Progress: &protocol.Progress{Attempt: fmt.Sprintf("a-%03d", i)}}
	}

	time.Sleep(100 * time.Millisecond)
	close(s.holdSnapshotEnd)

	for i := range messages {
		assert.Equal(t, fmt.Sprintf("a-%03d", i), recvProgress(t, s).Attempt)
	}
}

// The last Send of a connection that ended has returned before the next
// connection asks for the snapshot, so a message of the attempts that the ended
// one took and could not send is told by the snapshot. Here that Send returns
// 50 ms after its stream closed.
func TestAConnectionsLastSendReturnsBeforeTheNextSnapshot(t *testing.T) {
	first := newFakeStream(protocol.Welcome{Epoch: 1})
	first.stuckOnSnapshot, first.closeTakes = true, 50*time.Millisecond
	sending := make(chan bool, 2)
	att := &recordingAttempts{out: make(chan protocol.Outgoing, 4), snap: []protocol.Outgoing{{SnapshotDone: &protocol.SnapshotDone{}}},
		onSnapshot: func() { sending <- first.sending.Load() }}
	h := newHarnessWaiting(t, shortSilence, &memoryStore{}, validUnlessEmpty, slog.New(slog.NewTextHandler(io.Discard, nil)), connector.WithAttempts(att))
	h.carrier.streams <- first
	h.carrier.streams <- newFakeStream(protocol.Welcome{Epoch: 1})
	run(t, h)

	for _, connection := range []string{"first", "second"} {
		select {
		case under := <-sending:
			assert.False(t, under, "a Send of the first connection is under way at the snapshot of the %s", connection)
		case <-time.After(5 * time.Second):
			t.Fatalf("the %s connection asked for no snapshot", connection)
		}
	}
}

// With no attempts of its own, the worker still ends its snapshot, so
// execution-controller sends it intents.
func TestAWorkerWithoutAttemptsStillEndsItsSnapshot(t *testing.T) {
	h := newHarness(t, &memoryStore{}, validUnlessEmpty)
	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)

	select {
	case m := <-s.sent:
		assert.NotNil(t, m.SnapshotDone)
	case <-time.After(5 * time.Second):
		t.Fatal("no SnapshotDone")
	}
}
