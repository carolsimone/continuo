package repository

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// MaxJobSizeRepository stores the maximum Job size each worker told, on the
// worker's row (worker_connections).
type MaxJobSizeRepository interface {
	// Store stores most as the maximum Job size the worker of l told on the
	// connection of instance that holds the lease l, and returns when it did,
	// on the database's clock and later than every time it returned for this
	// worker before. When another connection took the lease since, it stores
	// nothing and returns false.
	Store(ctx context.Context, instance string, l workerconn.Lease, most pkgmodel.MaxJobSizes) (time.Time, bool, error)
}
