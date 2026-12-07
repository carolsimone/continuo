package ports

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// WorkerIntentSender numbers a worker's unsent intents and lists the ones to
// send, in its own transaction.
type WorkerIntentSender interface {
	// NumberAndList numbers every unsent intent of the worker of l, oldest
	// first, from the higher of the worker's last number and `above` on without
	// gaps, under the lock of
	// the row of the worker's lease, held by instance at l's epoch (workerconn.ErrLeaseLost
	// otherwise), and returns, in number order, every numbered intent above
	// `above` that is not withdrawn: a Stop always, a Run or a Claim only
	// while its attempt still awaits an exit record, so an attempt that has an
	// answer is never run or claimed again.
	NumberAndList(ctx context.Context, instance string, l workerconn.Lease, above uint64) ([]workerconn.Intent, error)
}
