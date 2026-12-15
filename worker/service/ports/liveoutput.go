package ports

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// LiveOutput sends what the containers of the worker's attempts print to
// execution-controller while they print it, for the people who watch an
// attempt live. The owner of the attempts tells it what each read of an
// attempt's Job showed (Seen) and when the worker no longer holds the attempt
// (Release).
type LiveOutput interface {
	// Seen hands over what a read of the attempt's Job showed: every
	// container of the recipe that started is followed, once, until it
	// ended and all it printed was sent, or the attempt is released.
	Seen(ctx context.Context, attemptID string, obs attempt.Observation)
	// Release stops following the attempt's containers.
	Release(attemptID string)
}

// LogFollower opens the log of one container of a pod and follows it: the
// reader returns what the container printed from its first byte, then what
// it prints next as it prints it, and ends (io.EOF) once the container
// exited. It fails with ErrLogGone when the pod or the container is gone.
type LogFollower interface {
	FollowLog(ctx context.Context, pod, container string) (io.ReadCloser, error)
}

// ErrLogGone is the error of a log whose pod or container no longer exists.
var ErrLogGone = errors.New("the container's log is gone")

// OutputSender opens Output calls to execution-controller on the open
// connection (Connector.OpenOutput).
type OutputSender interface {
	// OpenOutput opens the Output call of one container of an attempt, which
	// started at startedAt, and returns execution-controller's answer to its
	// first message. It fails when no connection is open or the call breaks
	// before the answer.
	OpenOutput(ctx context.Context, attemptID, container string, startedAt time.Time) (OutputCall, OutputOpened, error)
}

// OutputOpened is execution-controller's answer to the first message of an
// Output call: how many bytes of the container's output it holds, whether it
// holds the container's end, and why it refuses the call (empty when it takes
// it).
type OutputOpened struct {
	StoredUpTo uint64
	Ended      bool
	Refused    string
}

// OutputCall is one open Output call.
type OutputCall interface {
	// Send sends data, the bytes at position offset of the container's output.
	Send(offset uint64, data []byte) error
	// End sends how the container ended, closes the worker's side and waits
	// until execution-controller stored every message of the call.
	End(end protocol.OutputEnd) error
	// Close abandons the call.
	Close()
}
