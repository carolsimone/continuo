package repository

import (
	"context"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// WorkerRefusalRepository counts the attempts each worker refused (an exit
// record whose ending is refused), by the worker_refusal word of the rule, in the transaction
// that first stores the refused exit record, so a record sent again is not
// counted twice. The workers' statuses read the counts back
// (WorkerStatusReader).
type WorkerRefusalRepository interface {
	// Count adds one to the refusals of the worker id names for rule.
	Count(ctx context.Context, id workerconn.Identity, rule pkgmodel.WorkerRefusal) error
}
