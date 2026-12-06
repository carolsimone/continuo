package repository

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/google/uuid"
)

// WorkerIntentRepository writes a worker's intents in the transaction that
// decides them, so the decision commits whether or not the worker is
// connected.
type WorkerIntentRepository interface {
	// WorkerOf names the worker that runs the tenant's attempts: the
	// tenant's worker that is not removed, the one whose lease is held first,
	// then the one connected last. found is false when the tenant has none.
	WorkerOf(ctx context.Context, tenantID string) (workerID string, found bool, err error)
	// AddRun writes a Run intent, with no number.
	AddRun(ctx context.Context, in workerconn.RunIntent) error
	// WithdrawUnsentRun withdraws the attempt's Run intent for because,
	// unless it already has a number: it reports whether it withdrew it. An
	// intent being numbered is waited for, so a withdrawn intent is never
	// sent.
	WithdrawUnsentRun(ctx context.Context, attempt uuid.UUID, because string) (bool, error)
	// SaveDoneUpTo raises the worker's saved "done up to" to n; a lower n
	// changes nothing.
	SaveDoneUpTo(ctx context.Context, id workerconn.Identity, n uint64) error
}
