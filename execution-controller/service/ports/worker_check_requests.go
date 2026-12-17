package ports

import (
	"context"
	"errors"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// WorkerCheckRequests stores a person's requests, from the worker page, that
// a worker run its checks again: one per worker, its latest. The
// execution-controller instance that holds the worker's lease takes each
// request once and sends the worker RunChecks.
type WorkerCheckRequests interface {
	// Request records a request that the worker id runs its checks again,
	// replacing an earlier one, sent or not. A worker execution-controller
	// has never seen, or one that was removed, is ErrWorkerUnknown.
	Request(ctx context.Context, id workerconn.Identity) error
	// TakeRequests returns the workers of held, the leases instance holds,
	// with a request not taken yet, while instance still holds their lease
	// at its epoch, and marks each of those requests taken, in one step. A
	// request made while no instance held the worker's lease is taken by the
	// instance that takes it next.
	TakeRequests(ctx context.Context, instance string, held []workerconn.Lease) ([]workerconn.Identity, error)
}

// ErrWorkerUnknown is the error, wrapped, of a request for a worker
// execution-controller has never seen, or one that was removed.
var ErrWorkerUnknown = errors.New("no such worker")

// CheckRequestSignal wakes when a request that a worker run its checks again
// was committed (worker_check_requests). Its channel holds at most one
// pending signal.
type CheckRequestSignal interface {
	Wake() <-chan struct{}
}
