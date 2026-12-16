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
	// Write adds a piece of the log of the read request. While the relay
	// holds LogReadWindow pieces the reader has not taken, it first waits, so
	// a log moves only as fast as the person who reads it: until ctx ends, or
	// LogReadStall passes with no piece taken (ErrLogReadStalled). A read its
	// reader closed takes no more pieces (ErrLogReadClosed). A Write that
	// fails adds nothing.
	Write(ctx context.Context, request string, piece workerconn.LogPiece) error
	// Read takes the pieces of the read request after the cursor after (from
	// the first, when it is empty), in order, at most LogReadWindow; when there is
	// none it waits up to wait for one, and returns none when none came. The
	// pieces it returns are gone from the relay.
	Read(ctx context.Context, request, after string, wait time.Duration) ([]workerconn.LogPiece, error)
	// Close forgets the read request; a Write of it after the Close fails
	// with ErrLogReadClosed.
	Close(ctx context.Context, request string) error
}

// LogReadConnections are the worker connections this instance holds
// (service/workerconn.Sessions), to which a read of a log goes.
type LogReadConnections interface {
	// ReadLog hands r to the connection this instance holds of r's worker,
	// to send; false when it holds none.
	ReadLog(r workerconn.LogRead) bool
}

// ErrLogReadClosed is the error of a Write to a read its reader closed: the
// person left, or gave up waiting.
var ErrLogReadClosed = errors.New("the log read is closed")

// ErrLogReadStalled is the error of a Write that waited LogReadStall for the
// reader to take a piece: a reader that vanished without closing the read.
var ErrLogReadStalled = errors.New("the log read's reader took nothing")

// LogReadStall is how long a Write waits for the reader to take a piece.
const LogReadStall = 2 * time.Minute

// LogReadWindow is how many pieces of a read the relay holds that the reader
// has not taken: a Write past them waits.
const LogReadWindow = 8
