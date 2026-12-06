package ports

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// WorkerIntentSender numbers a worker's unsent intents and lists the ones to
// send, in its own transaction.
type WorkerIntentSender interface {
	// NumberAndList numbers every unsent intent of the worker of l, oldest
	// first, from the worker's last number on without gaps, under the lock of
	// the row of the worker's lease, held by instance at l's epoch (workerconn.ErrLeaseLost
	// otherwise), and returns, in number order, every numbered intent above
	// `above` that is not withdrawn and whose attempt still awaits an exit
	// record.
	NumberAndList(ctx context.Context, instance string, l workerconn.Lease, above uint64) ([]workerconn.RunIntent, error)
}
