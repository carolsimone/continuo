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
	// ended and all that could be read of its log was sent, or the attempt is
	// released.
	Seen(ctx context.Context, attemptID string, obs attempt.Observation)
	// Release stops following the attempt's containers.
	Release(attemptID string)
}

// LogFollower opens the log of one container of a pod. Both of its reads
// return what the container printed from the first byte Kubernetes serves,
// hand over nothing the container did not print, and fail with ErrLogGone
// when the pod or the container is gone.
type LogFollower interface {
	// FollowLog follows the log: the reader returns what the container
	// printed, then what it prints next as it prints it, and ends (io.EOF)
	// once the container exited. It can end so earlier too, as when the API
	// server loses its connection to the kubelet, so its end says nothing of
	// the log's: only ReadPodLog of a container that ended does. The start of
	// a line may wait for the line's end or the container's. The reader ends
	// with ErrFollowCut when Kubernetes stopped following the log early; a
	// log it cannot follow that holds nothing yet may fail to open instead.
	FollowLog(ctx context.Context, pod, container string) (io.ReadCloser, error)
	// ReadPodLog reads the log without following it: the reader ends
	// (io.EOF) where the log ends at that moment. A connection between the
	// API server and the kubelet that breaks can end it so earlier, which
	// only a second read can tell. Kubernetes can serve it when it cannot
	// follow the log, so it is the read for a container that has ended.
	ReadPodLog(ctx context.Context, pod, container string) (io.ReadCloser, error)
}

// ErrLogGone is the error of a log whose pod or container no longer exists.
var ErrLogGone = errors.New("the container's log is gone")

// ErrFollowCut ends a followed log Kubernetes stopped following while more
// of it may come, as the kubelet does when its machine has no inotify
// instance left. The bytes read before it are the log's, and the log may
// hold more already.
var ErrFollowCut = errors.New("the follow of the container's log was cut short")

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
