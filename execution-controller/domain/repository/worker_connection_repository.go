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
	// source address, the worker's version, readiness and clock offset, and
	// when the lease was taken, and makes the lease valid for validFor. When
	// the worker had no working connection (its last one closed, or a lease
	// nobody renewed ran out), it records how long it was offline, in the same
	// statement. It returns the lease the connection now holds and the
	// database's time as it answers, with no wait for a lock in it. A removed
	// worker takes no lease: workerconn.ErrWorkerRemoved.
	Take(ctx context.Context, t workerconn.Taking, validFor time.Duration) (workerconn.Lease, time.Time, error)
	// Renew makes every lease of held that instance still holds, at its
	// epoch, valid for validFor more and renewed now, in one statement, and
	// returns the database's time, as Take does, and each lease of held it did
	// not renew: one another connection took since (LossTaken), or one of a
	// removed worker (LossRemoved), which is left as it is.
	Renew(ctx context.Context, instance string, held []workerconn.Lease, validFor time.Duration) (time.Time, []workerconn.LostLease, error)
	// Release ends the lease l of instance after its connection closed for
	// reason: it counts one disconnect for reason and, while instance still
	// holds the lease at l's epoch, clears the holder and valid_until and
	// records when the connection closed, in one statement. A lease another
	// connection took since is left alone. workerconn.NoDisconnect
	// (the older connection of a takeover, or one that ended before Welcome)
	// counts no disconnect.
	Release(ctx context.Context, instance string, l workerconn.Lease, reason workerconn.DisconnectReason) error
	// Report records the worker's readiness and clock offset that the
	// connection holding the lease l of instance reported after Hello. A
	// lease another connection took since is left alone.
	Report(ctx context.Context, instance string, l workerconn.Lease, r workerconn.CheckReport) error
	// CountTakeover counts one takeover on the worker's row (a connection
	// that kept sending messages and stayed open after a newer one took the
	// worker's lease) and returns who holds the lease now.
	CountTakeover(ctx context.Context, id workerconn.Identity) (workerconn.Holder, error)
	WorkerStatusReader
	WorkerRemovalRepository
}

// WorkerStatusReader reads every worker's connection from worker_connections
// and the tables beside it, the same on every execution-controller instance.
type WorkerStatusReader interface {
	// Statuses returns the connection of every worker that is not removed
	// (a removed worker is cut off on purpose), ordered by tenant and
	// worker, with its disconnects and offline spells, and the database's
	// time it was read at.
	Statuses(ctx context.Context) ([]workerconn.Status, time.Time, error)
}

// WorkerRemovalRepository reads the deny list of removed workers
// (worker_removals).
type WorkerRemovalRepository interface {
	// Removed reports whether the worker is on the deny list.
	Removed(ctx context.Context, id workerconn.Identity) (bool, error)
}
