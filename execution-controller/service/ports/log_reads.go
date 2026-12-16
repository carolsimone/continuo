package ports

import (
	"context"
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
	// holds LogReadWindow pieces the reader has not taken, it first waits,
	// until ctx ends, so a log moves only as fast as the person who reads it;
	// a Write whose ctx ends adds nothing.
	Write(ctx context.Context, request string, piece workerconn.LogPiece) error
	// Read takes the pieces of the read request after the cursor after (from
	// the first, when it is empty), in order, at most LogReadWindow; when there is
	// none it waits up to wait for one, and returns none when none came. The
	// pieces it returns are gone from the relay.
	Read(ctx context.Context, request, after string, wait time.Duration) ([]workerconn.LogPiece, error)
	// Close forgets the read request.
	Close(ctx context.Context, request string) error
}

// LogReadWindow is how many pieces of a read the relay holds that the reader
// has not taken: a Write past them waits.
const LogReadWindow = 8
