package model

import (
	"time"

	"github.com/google/uuid"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// OutputKind is what one piece of a container's live output says.
type OutputKind string

const (
	// OutputStarted says the container started running, at At.
	OutputStarted OutputKind = "started"
	// OutputPrinted is bytes the container printed: Data, whose first byte
	// is at position Offset of the container's output.
	OutputPrinted OutputKind = "printed"
	// OutputEnded says the container ended, at At (zero when Kubernetes gives
	// no end time), with ExitCode and Kubernetes's Reason.
	OutputEnded OutputKind = "ended"
)

// OutputPiece is one piece of the live output of one container of an
// attempt, as the worker sends it: the people who watch the attempt read the
// pieces in the order the live buffer took them.
type OutputPiece struct {
	Container string
	Kind      OutputKind
	At        time.Time
	Offset    uint64
	Data      []byte
	ExitCode  int32
	Reason    string
}

// End is the position just past the piece's bytes.
func (p OutputPiece) End() uint64 { return p.Offset + uint64(len(p.Data)) }

// OutputEntry is a piece the live buffer holds, with its cursor: the
// position in the buffer after which a reader that holds the entry reads on.
type OutputEntry struct {
	Cursor string
	OutputPiece
}

// OutputHeld is what the live buffer holds of one container of an attempt:
// how many bytes of its output (UpTo, the position just past the last byte
// it took) and whether it holds the container's end.
type OutputHeld struct {
	UpTo  uint64
	Ended bool
}

// TaskAttempt names a production attempt: the task it is a try at, and its number,
// 0 for the task's first.
type TaskAttempt struct {
	TaskID  uuid.UUID
	Attempt int
}

// WatchedAttempt is what a watch of a production attempt's live output reads
// of the attempt and of its worker's connection.
type WatchedAttempt struct {
	ID       uuid.UUID
	TenantID string
	// WorkerID is the worker that runs the attempt; empty until the attempt
	// is handed to one.
	WorkerID string
	// AcceptedAt is when the worker accepted the attempt's Run; nil until it
	// did.
	AcceptedAt *time.Time
	// Status is the attempt's status in the last report of it; empty before
	// any.
	Status pkgmodel.AttemptStatus
	// WorkerUp is whether a connection of the worker holds a valid lease;
	// WorkerDownSince is when the last one was seen to close (nil while one
	// holds it, and when no instance saw it close).
	WorkerUp        bool
	WorkerDownSince *time.Time
	// CustomerLog is where the customer's bucket holds the attempt's full
	// log, as its exit record named it (empty before one did), and
	// CustomerLogComplete whether that copy is complete.
	CustomerLog         string
	CustomerLogComplete bool
}

// Ended reports whether the attempt ended: its last report is succeeded,
// failed or stopped.
func (a WatchedAttempt) Ended() bool {
	switch a.Status {
	case pkgmodel.AttemptStatusSucceeded, pkgmodel.AttemptStatusFailed, pkgmodel.AttemptStatusStopped:
		return true
	}
	return false
}

// WorkerConnectionState is whether the connection of the worker that runs a
// watched attempt is up, and since when it is down.
type WorkerConnectionState struct {
	WorkerID  string
	Up        bool
	DownSince *time.Time
}

// ConnectionState is the state of a's worker's connection.
func (a WatchedAttempt) ConnectionState() WorkerConnectionState {
	return WorkerConnectionState{WorkerID: a.WorkerID, Up: a.WorkerUp, DownSince: a.WorkerDownSince}
}

// Equal reports whether s and o say the same.
func (s WorkerConnectionState) Equal(o WorkerConnectionState) bool {
	if s.WorkerID != o.WorkerID || s.Up != o.Up || (s.DownSince == nil) != (o.DownSince == nil) {
		return false
	}
	return s.DownSince == nil || s.DownSince.Equal(*o.DownSince)
}

// WatchEvent is one event of a watch of an attempt: exactly one field is set.
type WatchEvent struct {
	// Entry is an entry of the live buffer.
	Entry *OutputEntry
	// Accepted is when the worker accepted the attempt's Run.
	Accepted *time.Time
	// Connection is the state of the worker's connection, sent when it
	// changes.
	Connection *WorkerConnectionState
	// Numbers are the attempt's newest live numbers, without its query list.
	Numbers *KeptNumbers
	// Queries is the attempt's query list so far, which can be empty. It is sent
	// when it changed, ahead of the numbers that came with it.
	Queries *[]pkgmodel.ListedQuery
	// Ended is the attempt's status once it ended: the watch's last event.
	Ended pkgmodel.AttemptStatus
}
