package ports

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/telemetryexport"
)

// SpanExport is node telemetry export: it sends the spans of each attempt to the
// address the tenant set (service/spanexport).
type SpanExport interface {
	// Stored sends the spans of the attempt that task names and rec describes, whose
	// exit record execution-controller stored, as the worker learned at at. It waits
	// for nothing: spans that find no room are dropped.
	Stored(task protocol.TaskAttempt, rec attempt.Record, at time.Time)
}

// SpanReceiver is what takes the spans at the address the tenant set
// (adapters/otlpexport).
type SpanReceiver interface {
	// Send sends the spans of traces in one request. It returns how many of them the
	// receiver refused while it took the rest. After an error the receiver may have
	// taken none of them: ErrSpansRefused says that sending them again is of no use,
	// and after any other error the same traces can be sent again. No request comes
	// sooner than a SendLaterError says.
	Send(ctx context.Context, traces []telemetryexport.Trace) (refused int, err error)
}

// ErrSpansRefused is the error, wrapped, of a Send whose spans the receiver will not
// take, however often they are sent.
var ErrSpansRefused = errors.New("the receiver refused the spans")

// SendLaterError is the error, wrapped, of a Send that the receiver asked to repeat
// no sooner than After from now.
type SendLaterError struct {
	After time.Duration
	Err   error
}

func (e *SendLaterError) Error() string { return e.Err.Error() }

func (e *SendLaterError) Unwrap() error { return e.Err }

// SpanCounts counts what became of the spans of node telemetry export.
type SpanCounts interface {
	SpansSent(spans int)
	SpansDropped(why telemetryexport.Drop, spans int)
}
