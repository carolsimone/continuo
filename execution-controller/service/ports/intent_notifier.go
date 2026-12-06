package ports

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// IntentNotifier tells every execution-controller instance that a worker has
// a new intent, once the transaction that wrote it has committed, so the
// instance holding the worker's lease numbers and sends it.
type IntentNotifier interface {
	Notify(ctx context.Context, id workerconn.Identity) error
}
