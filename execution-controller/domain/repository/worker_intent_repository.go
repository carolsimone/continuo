package repository

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// WorkerIntentRepository writes a worker's intents in the transaction that
// decides them, so the decision commits whether or not the worker is
// connected.
type WorkerIntentRepository interface {
	// WorkerOf names the worker that runs the tenant's attempts: the
	// tenant's worker that is not removed, the one whose lease is held first,
	// then the one connected last, with the protocol version spoken on its
	// current or last connection. found is false when the tenant has none.
	WorkerOf(ctx context.Context, tenantID string) (worker workerconn.TenantWorker, found bool, err error)
	// AddRun writes a Run intent, with no number, and where
	// execution-controller keeps each file its recipe names.
	AddRun(ctx context.Context, in workerconn.RunIntent) error
	// RunFile returns where execution-controller keeps the file of the id
	// that the recipe of the attempt's Run intent for the worker id names;
	// found is false when the worker has no Run intent of the attempt or its
	// recipe names no such file.
	RunFile(ctx context.Context, id workerconn.Identity, attempt uuid.UUID, file string) (place workerconn.FilePlace, found bool, err error)
	// AddStop writes a Stop intent of the attempt for the worker id names,
	// with no number. Writing it again changes nothing.
	AddStop(ctx context.Context, id workerconn.Identity, attempt uuid.UUID) error
	// AddStopRun writes, with no number, the StopRun of run for the worker id
	// names, naming attempts: the attempts of the run it awaits an exit record
	// of. A worker has at most one unsent StopRun of a run: writing it again
	// while it is unsent adds the attempts it did not name. Once one is sent,
	// a new one names only the attempts no sent StopRun of the run named, and
	// none is written when the sent StopRuns of the run named them all (a sent
	// StopRun does not change). The cancel's transaction holds the
	// run's lock, so two cancels of one run never write at once.
	AddStopRun(ctx context.Context, id workerconn.Identity, run uuid.UUID, attempts []uuid.UUID) error
	// AddClaim writes a Claim intent of the attempt for the worker id names,
	// with no number. Writing it again changes nothing.
	AddClaim(ctx context.Context, id workerconn.Identity, attempt uuid.UUID) error
	// HoldLease locks the row of the worker's lease until the transaction ends,
	// when instance holds it at l's epoch (workerconn.ErrLeaseLost, wrapped,
	// otherwise), so what the transaction decides from the worker's report
	// cannot be decided by a connection a newer one replaced.
	HoldLease(ctx context.Context, instance string, l workerconn.Lease) error
	// WithdrawUnsentRun withdraws the attempt's Run intent for because,
	// unless it already has a number: it reports whether it withdrew it. An
	// intent being numbered is waited for, so a withdrawn intent is never
	// sent.
	WithdrawUnsentRun(ctx context.Context, attempt uuid.UUID, because pkgmodel.IntentWithdrawalReason) (bool, error)
	// SaveDoneUpTo raises the worker's saved "done up to" to n; a lower n
	// changes nothing.
	SaveDoneUpTo(ctx context.Context, id workerconn.Identity, n uint64) error
}
