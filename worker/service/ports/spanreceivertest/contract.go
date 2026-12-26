package spanreceivertest

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/pkg/nodetelemetry"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Receiver is a ports.SpanReceiver whose other side a test decides.
type Receiver interface {
	ports.SpanReceiver
	// Set makes the other side do answer with every request from now on.
	Set(answer Answer)
	// Took returns the traces of the requests the other side took spans of, in the
	// order they came.
	Took() []telemetryexport.Trace
	// Asked is how many requests came, the ones the other side took no spans of
	// included.
	Asked() int
}

// RunContract holds what newReceiver returns to the behaviour every
// ports.SpanReceiver shares: what is sent arrives whole, and the error of a request
// that did not get through says whether and when to send it again.
func RunContract(t *testing.T, newReceiver func(t *testing.T) Receiver) {
	traces := []telemetryexport.Trace{Trace(1, 3), Trace(2, 1)}

	t.Run("every trace of a request arrives as it is", func(t *testing.T) {
		r := newReceiver(t)
		for _, sent := range [][]telemetryexport.Trace{traces, {Trace(3, 2)}} {
			refused, err := r.Send(t.Context(), sent)
			require.NoError(t, err)
			assert.Zero(t, refused)
		}
		assert.Equal(t, []telemetryexport.Trace{Trace(1, 3), Trace(2, 1), Trace(3, 2)}, r.Took())
	})

	t.Run("a receiver that refuses some spans says how many", func(t *testing.T) {
		r := newReceiver(t)
		r.Set(TakesAllButOne)
		refused, err := r.Send(t.Context(), traces)
		require.NoError(t, err)
		assert.Equal(t, 1, refused)
	})

	t.Run("spans that are refused for good are told apart", func(t *testing.T) {
		r := newReceiver(t)
		r.Set(Refuses)
		_, err := r.Send(t.Context(), traces)
		require.ErrorIs(t, err, ports.ErrSpansRefused)
		assert.Empty(t, r.Took())
	})

	t.Run("one Send is one request, whatever the answer", func(t *testing.T) {
		r := newReceiver(t)
		for sent, answer := range []Answer{Takes, TakesAllButOne, Refuses, IsBusy} {
			r.Set(answer)
			_, _ = r.Send(t.Context(), traces)
			assert.Equal(t, sent+1, r.Asked())
		}
	})

	t.Run("a busy receiver says when to send again", func(t *testing.T) {
		r := newReceiver(t)
		r.Set(IsBusy)
		_, err := r.Send(t.Context(), traces)
		require.NotErrorIs(t, err, ports.ErrSpansRefused)
		var later *ports.SendLaterError
		require.ErrorAs(t, err, &later)
		assert.Equal(t, BusyFor, later.After)

		r.Set(Takes)
		_, err = r.Send(t.Context(), traces)
		require.NoError(t, err)
		assert.Equal(t, traces, r.Took(), "the same traces go through later")
	})

	t.Run("spans no receiver was there for can be sent again", func(t *testing.T) {
		r := newReceiver(t)
		r.Set(IsAway)
		_, err := r.Send(t.Context(), traces)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ports.ErrSpansRefused)
	})

	t.Run("a Send whose context is over asks the receiver nothing", func(t *testing.T) {
		r := newReceiver(t)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := r.Send(ctx, traces)
		require.ErrorIs(t, err, context.Canceled)
		assert.Zero(t, r.Asked())
	})

	t.Run("a receiver that never answers holds a request no longer than its context", func(t *testing.T) {
		r := newReceiver(t)
		r.Set(Hangs)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		asked := time.Now()
		_, err := r.Send(ctx, traces)
		require.Error(t, err)
		assert.NotErrorIs(t, err, ports.ErrSpansRefused)
		assert.Less(t, time.Since(asked), 5*time.Second)
	})
}

// Trace is a trace of n and its number of spans, with each kind of value an
// attribute can have. Two traces of another n share no ID.
func Trace(n byte, spans int) telemetryexport.Trace {
	start := time.Unix(1_800_000_000, 5).UTC()
	trace := telemetryexport.Trace{ID: telemetryexport.TraceID{n, 1}, Attributes: []telemetryexport.Attribute{
		{Name: nodetelemetry.AttrTenantID, Value: "acme"}, {Name: nodetelemetry.AttrAttemptNumber, Value: int64(n)}}}
	root := telemetryexport.Span{ID: telemetryexport.SpanID{n, 1}, Name: nodetelemetry.SpanAttempt, Start: start, End: start.Add(time.Minute),
		Attributes: []telemetryexport.Attribute{{Name: nodetelemetry.AttrCPUTime, Value: 2.5}}}
	for i := range spans {
		span := telemetryexport.Span{ID: telemetryexport.SpanID{n, byte(i + 1)}, Parent: root.ID, Name: "SELECT", Start: start.Add(time.Second),
			End: start.Add(2 * time.Second), Client: true, Failed: i == 1,
			Attributes: []telemetryexport.Attribute{{Name: nodetelemetry.AttrQueryBeforeCodeStart, Value: i == 1}}}
		if i == 0 {
			span = root
		}
		trace.Spans = append(trace.Spans, span)
	}
	return trace
}
