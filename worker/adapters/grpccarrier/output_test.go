package grpccarrier_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeOutputs is what the fake execution-controller holds of the Output
// calls: each container's bytes by position, its end, every message as it
// arrived, and how it answers.
type fakeOutputs struct {
	mu       sync.Mutex
	held     map[string][]byte
	ends     map[string]*workerv1.OutputEnd
	messages map[string][]*workerv1.OutputChunk
	refuse   string
	// readEvery, when set, is how long the fake waits before it reads each
	// message after the first: a slow reader.
	readEvery time.Duration
}

func (o *fakeOutputs) init() {
	if o.held == nil {
		o.held, o.ends, o.messages = map[string][]byte{}, map[string]*workerv1.OutputEnd{}, map[string][]*workerv1.OutputChunk{}
	}
}

// Output answers the first message with what the fake holds of the
// container, or its refusal, then keeps each message's bytes at their
// position, once, and the end.
func (f *fakeEC) Output(s workerv1.WorkerConnection_OutputServer) error {
	o := &f.outputs
	first, err := s.Recv()
	if err != nil {
		return err
	}
	key := first.GetAttempt() + "/" + first.GetContainer()
	o.mu.Lock()
	o.init()
	o.messages[key] = append(o.messages[key], first)
	answer := &workerv1.OutputAnswer{StoredUpTo: uint64(len(o.held[key])), Ended: o.ends[key] != nil, Refused: o.refuse}
	slow := o.readEvery
	o.mu.Unlock()
	if err := s.Send(answer); err != nil || answer.Refused != "" {
		return err
	}
	for {
		if slow > 0 {
			time.Sleep(slow)
		}
		m, err := s.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		o.mu.Lock()
		o.messages[key] = append(o.messages[key], m)
		held := o.held[key]
		if end := m.GetOffset() + uint64(len(m.GetData())); end > uint64(len(held)) && m.GetOffset() <= uint64(len(held)) {
			o.held[key] = append(held, m.GetData()[uint64(len(held))-m.GetOffset():]...)
		}
		if m.GetEnd() != nil {
			o.ends[key] = m.GetEnd()
		}
		o.mu.Unlock()
	}
}

// One container's output crosses the carrier: the first message names the
// attempt, the container and its start, the answer says what
// execution-controller holds, each chunk carries its position, and End
// returns once execution-controller stored the end.
func TestAContainersOutputCrossesTheCarrier(t *testing.T) {
	f := startFakeEC(t)
	f.outputs.init()
	f.outputs.held["a-1/dbt-job"] = []byte("ab")
	stream, _ := openStream(t, f)
	startedAt := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	finishedAt := startedAt.Add(time.Minute)

	call, opened, err := stream.Output(t.Context(), "a-1", "dbt-job", startedAt)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), opened.StoredUpTo)
	assert.False(t, opened.Ended)
	assert.Empty(t, opened.Refused)
	require.NoError(t, call.Send(2, []byte("cd")))
	require.NoError(t, call.Send(4, []byte("e\n")))
	require.NoError(t, call.End(protocol.OutputEnd{ExitCode: 3, Reason: "Error", FinishedAt: finishedAt}))
	call.Close()

	f.outputs.mu.Lock()
	defer f.outputs.mu.Unlock()
	assert.Equal(t, "abcde\n", string(f.outputs.held["a-1/dbt-job"]))
	end := f.outputs.ends["a-1/dbt-job"]
	require.NotNil(t, end, "End returns once the end is stored")
	assert.Equal(t, int32(3), end.GetExitCode())
	assert.Equal(t, "Error", end.GetReason())
	assert.True(t, end.GetFinishedAt().AsTime().Equal(finishedAt))
	first := f.outputs.messages["a-1/dbt-job"][0]
	assert.Equal(t, "a-1", first.GetAttempt())
	assert.Equal(t, "dbt-job", first.GetContainer())
	assert.True(t, first.GetStartedAt().AsTime().Equal(startedAt))
	assert.Empty(t, first.GetData())
	assert.Equal(t, uint64(2), f.outputs.messages["a-1/dbt-job"][1].GetOffset())
}

// The end of a container with no end time crosses the carrier with the zero time,
// which execution-controller reads as no time.
func TestAnEndWithNoTimeCrossesTheCarrierWithTheZeroTime(t *testing.T) {
	f := startFakeEC(t)
	f.outputs.init()
	stream, _ := openStream(t, f)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	call, _, err := stream.Output(ctx, "a-1", "dbt-job", time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	require.NoError(t, err)

	require.NoError(t, call.End(protocol.OutputEnd{ExitCode: 137, Reason: "ContainerStatusUnknown"}))
	call.Close()

	f.outputs.mu.Lock()
	defer f.outputs.mu.Unlock()
	end := f.outputs.ends["a-1/dbt-job"]
	require.NotNil(t, end)
	assert.Equal(t, int32(137), end.GetExitCode())
	assert.Equal(t, "ContainerStatusUnknown", end.GetReason())
	require.NotNil(t, end.GetFinishedAt(), "a time left out would read as 1970")
	assert.True(t, end.GetFinishedAt().AsTime().IsZero())
}

// A refused call returns execution-controller's reason and its end.
func TestARefusedOutputCallSaysWhy(t *testing.T) {
	f := startFakeEC(t)
	f.outputs.refuse = "attempt a-1 is not an attempt of worker worker"
	stream, _ := openStream(t, f)
	call, opened, err := stream.Output(t.Context(), "a-1", "dbt-job", time.Now())
	require.NoError(t, err)
	defer call.Close()
	assert.Equal(t, "attempt a-1 is not an attempt of worker worker", opened.Refused)
}

// A flood of output never holds back an intent: while 50 containers send
// their output as fast as they can on the same connection, which
// execution-controller reads slowly, a Stop arrives in under two seconds,
// because each call has its own flow control.
func TestAFloodOfOutputNeverHoldsBackAnIntent(t *testing.T) {
	f := startFakeEC(t)
	f.outputs.readEvery = 10 * time.Millisecond
	f.push = make(chan *workerv1.ToWorker, 1)
	stream, _ := openStream(t, f)
	require.NoError(t, stream.Send(protocol.Outgoing{Hello: &protocol.Hello{WorkerID: "worker", ProtocolVersions: []uint32{workerprotocol.ProtocolVersion}}}))
	_, err := stream.Recv()
	require.NoError(t, err)

	flood(t, stream, 50)
	time.Sleep(500 * time.Millisecond) // the output is under way and its windows are full

	sent := time.Now()
	f.push <- &workerv1.ToWorker{Protocol: workerprotocol.ProtocolVersion, Body: &workerv1.ToWorker_Intent{Intent: &workerv1.Intent{
		Number: 9, Epoch: 3, Kind: &workerv1.Intent_Stop{Stop: &workerv1.Stop{Attempt: "a-1"}}}}}
	in, err := stream.Recv()
	require.NoError(t, err)
	arrived := time.Since(sent)
	require.NotNil(t, in.Intent)
	assert.Equal(t, &protocol.Stop{Attempt: "a-1"}, in.Intent.Stop)
	assert.Less(t, arrived, 2*time.Second, "the Stop arrived %s after it was sent", arrived)
}

// flood opens n Output calls on stream, each sending full chunks as fast as
// the connection takes them, until the test ends.
func flood(tb testing.TB, stream ports.Stream, n int) {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	tb.Cleanup(func() { cancel(); wg.Wait() })
	chunk := make([]byte, workerprotocol.OutputChunkBytes)
	for i := range n {
		call, _, err := stream.Output(ctx, fmt.Sprintf("a-%d", i), "dbt-job", time.Now())
		require.NoError(tb, err)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer call.Close()
			for at := uint64(0); ctx.Err() == nil; at += uint64(len(chunk)) {
				if call.Send(at, chunk) != nil {
					return
				}
			}
		}()
	}
}
