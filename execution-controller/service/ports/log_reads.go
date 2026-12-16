package ports

import (
	"context"
	"errors"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// LogReadRelay carries the reads of attempts' full logs between the
// execution-controller instances: a read's request, from the instance a
// person reached to every instance, and the log's pieces, from the instance
// that holds the worker's connection back to the one that asked. It holds a
// read's pieces only while they pass, and forgets them soon after.
type LogReadRelay interface {
	// Ask sends the read r to every instance that listens (Requests).
	Ask(ctx context.Context, r workerconn.LogRead) error
	// Requests hands take every read any instance asks for from the moment
	// it is called, until ctx ends or the relay fails.
	Requests(ctx context.Context, take func(workerconn.LogRead)) error
	// Open starts the read request, before it is asked for: its pieces are
	// taken while its reader reads.
	Open(ctx context.Context, request string) error
	// Write adds a piece of the log of the read request. While the relay
	// holds LogReadWindow pieces the reader has not taken, it first waits, so
	// a log moves only as fast as the person who reads it, until ctx ends. A
	// read that was never opened, that its reader closed, or whose reader
	// read nothing for the relay's stall time (its instance stopped, or the
	// person's browser stopped taking the log) takes no piece
	// (ErrLogReadClosed). A Write that fails adds nothing.
	Write(ctx context.Context, request string, piece workerconn.LogPiece) error
	// Read takes the pieces of the read request after the cursor after (from
	// the first, when it is empty), in order, at most LogReadWindow; when there is
	// none it waits up to wait for one, and returns none when none came. The
	// pieces it returns are gone from the relay, and each Read counts as
	// reading.
	Read(ctx context.Context, request, after string, wait time.Duration) ([]workerconn.LogPiece, error)
	// Close forgets the read request; a Write of it after the Close fails
	// with ErrLogReadClosed, however late it comes.
	Close(ctx context.Context, request string) error
}

// LogReadConnections are the worker connections this instance holds
// (service/workerconn.Sessions), to which a read of a log goes.
type LogReadConnections interface {
	// ReadLog hands r to the connection this instance holds of r's worker,
	// to send; false when it holds none.
	ReadLog(r workerconn.LogRead) bool
}

// ErrLogReadClosed is the error of a Write to a read nobody reads: one never
// opened, one its reader closed (the person left, or gave up waiting), or one
// whose reader read nothing for the relay's stall time.
var ErrLogReadClosed = errors.New("nobody reads the log any more")

// LogReadWindow is how many pieces of a read the relay holds that the reader
// has not taken: a Write past them waits.
const LogReadWindow = 8
