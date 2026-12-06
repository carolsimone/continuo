package connector_test

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/connector"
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
}

func (a *recordingAttempts) DoneUpTo() uint64 { a.mu.Lock(); defer a.mu.Unlock(); return a.done }
func (a *recordingAttempts) Welcomed(saved uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.welcomed = append(a.welcomed, saved)
}
func (a *recordingAttempts) Take(_ context.Context, in protocol.Intent) error {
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

func (a *recordingAttempts) snapshot() ([]uint64, []protocol.Intent, []protocol.ExitStored) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]uint64(nil), a.welcomed...), append([]protocol.Intent(nil), a.taken...), append([]protocol.ExitStored(nil), a.stored...)
}

// recvExit skips other messages until an exit record arrives.
func recvExit(t *testing.T, s *fakeStream) attempt.Record {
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
	att.out <- protocol.Outgoing{Exit: &attempt.Record{Attempt: "a-7", Ending: pkgmodel.WorkerEndingNone}}

	assert.Equal(t, "a-7", recvExit(t, s).Attempt)
	require.Eventually(t, func() bool {
		welcomed, taken, stored := att.snapshot()
		return len(welcomed) == 1 && len(taken) == 1 && len(stored) == 1
	}, 5*time.Second, 10*time.Millisecond)
	welcomed, taken, stored := att.snapshot()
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
	_, _, err := h.conn.DeliverLog(context.Background(), "a-1", "log")
	assert.Error(t, err, "no connection is open")

	s := newFakeStream(protocol.Welcome{Epoch: 1})
	h.carrier.streams <- s
	run(t, h)
	recvHello(t, s)
	require.Eventually(t, func() bool {
		location, _, err := h.conn.DeliverLog(context.Background(), "a-1", "Running with dbt")
		return err == nil && location == "logs/a-1.log"
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, "Running with dbt", s.delivered("a-1"))
}
