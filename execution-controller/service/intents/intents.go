// Package intents tells every execution-controller instance that a worker
// has a new intent, once the transaction that wrote it committed, so the
// instance that holds the worker's lease numbers and sends it at once.
package intents

import (
	"context"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// notifyTimeout bounds telling the instances of a new intent.
const notifyTimeout = 10 * time.Second

// Notify tells every instance, through n, that the worker id names has a new
// intent of kind (Run, Stop, StopRun or Claim, for the log). A nil n tells
// none. A failure is logged and changes nothing else: the instance that
// holds the worker's lease sends the intent at its next heartbeat interval
// anyway.
func Notify(n ports.IntentNotifier, logger *slog.Logger, id workerconn.Identity, kind string) {
	if n == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), notifyTimeout)
	defer cancel()
	if err := n.Notify(ctx, id); err != nil {
		logger.Warn("Telling the instances of a new intent failed; the instance that holds the worker's lease sends it at its next heartbeat interval",
			"tenant", id.TenantID, "worker", id.WorkerID, "kind", kind, "error", err)
	}
}
