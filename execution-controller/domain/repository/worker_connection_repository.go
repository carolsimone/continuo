package repository

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// WorkerConnectionRepository stores the workers' leases (worker_connections)
// and reads the deny list of removed workers (worker_removals). Every time it
// writes or returns is the database's clock.
type WorkerConnectionRepository interface {
	// Take gives the worker's lease to the connection t describes: it raises
	// the epoch, names t's instance as the holder, records the connection's
	// source address and readiness, and makes the lease valid for validFor.
	// It returns the lease the connection now holds and the database's time.
	// A removed worker takes no lease: workerconn.ErrWorkerRemoved.
	Take(ctx context.Context, t workerconn.Taking, validFor time.Duration) (workerconn.Lease, time.Time, error)
	// Renew makes every lease of held that instance still holds, at its
	// epoch, valid for validFor more, in one statement, and returns the
	// database's time and each lease of held it did not renew: one another
	// connection took since (LossTaken), or one of a removed worker
	// (LossRemoved), which is left as it is.
	Renew(ctx context.Context, instance string, held []workerconn.Lease, validFor time.Duration) (time.Time, []workerconn.LostLease, error)
	// Release ends the lease l of instance after its connection closed: it
	// clears the holder and valid_until and records when the connection
	// closed. A lease another connection took since is left alone.
	Release(ctx context.Context, instance string, l workerconn.Lease) error
	// CountTakeover counts one takeover on the worker's row (a connection
	// that kept sending messages and stayed open after a newer one took the
	// worker's lease) and returns who holds the lease now.
	CountTakeover(ctx context.Context, id workerconn.Identity) (workerconn.Holder, error)
	WorkerRemovalRepository
}

// WorkerRemovalRepository reads the deny list of removed workers
// (worker_removals).
type WorkerRemovalRepository interface {
	// Removed reports whether the worker is on the deny list.
	Removed(ctx context.Context, id workerconn.Identity) (bool, error)
}
