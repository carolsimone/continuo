package repository

import (
	"context"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

// MaxJobSizeRepository keeps one maximum Job size per tenant: the latest one
// the tenant's worker told.
type MaxJobSizeRepository interface {
	// Save keeps most, told at toldAt, as the tenant's maximum Job size. It
	// changes nothing when the tenant's kept one was told at the same time or
	// later, so events may be saved in any order and more than once.
	Save(ctx context.Context, tenantID string, toldAt time.Time, most pkg_model.MaxJobSizes) error
	// Get returns the tenant's maximum Job size, and false when its worker has
	// told none.
	Get(ctx context.Context, tenantID string) (pkg_model.MaxJobSizes, bool, error)
}
