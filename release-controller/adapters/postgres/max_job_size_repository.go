package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/release-controller/domain/repository"
)

// MaxJobSizeRepository is the Postgres-backed implementation of
// repository.MaxJobSizeRepository over worker_max_job_sizes, whose
// max_job_sizes column holds the document events.EncodeMaxJobSizes writes.
type MaxJobSizeRepository struct{ q Queryer }

// NewMaxJobSizeRepository constructs a MaxJobSizeRepository bound to the given
// Queryer.
func NewMaxJobSizeRepository(q Queryer) *MaxJobSizeRepository {
	return &MaxJobSizeRepository{q: q}
}

var _ repository.MaxJobSizeRepository = (*MaxJobSizeRepository)(nil)

// Save upserts the tenant's row, only when the stored one was told earlier.
func (m *MaxJobSizeRepository) Save(ctx context.Context, tenantID string, toldAt time.Time, most pkg_model.MaxJobSizes) error {
	if _, err := m.q.ExecContext(ctx, `
		INSERT INTO worker_max_job_sizes (tenant_id, max_job_sizes, told_at)
		VALUES ($1, $2::jsonb, $3)
		ON CONFLICT (tenant_id) DO UPDATE
		   SET max_job_sizes = excluded.max_job_sizes, told_at = excluded.told_at
		 WHERE worker_max_job_sizes.told_at < excluded.told_at`,
		tenantID, string(pkgevents.EncodeMaxJobSizes(most)), toldAt); err != nil {
		return fmt.Errorf("save the maximum Job size of tenant %s: %w", tenantID, err)
	}
	return nil
}

// Get reads the tenant's row.
func (m *MaxJobSizeRepository) Get(ctx context.Context, tenantID string) (pkg_model.MaxJobSizes, bool, error) {
	var raw []byte
	err := m.q.GetContext(ctx, &raw, `SELECT max_job_sizes FROM worker_max_job_sizes WHERE tenant_id = $1`, tenantID)
	if errors.Is(err, sql.ErrNoRows) {
		return pkg_model.MaxJobSizes{}, false, nil
	}
	if err != nil {
		return pkg_model.MaxJobSizes{}, false, fmt.Errorf("read the maximum Job size of tenant %s: %w", tenantID, err)
	}
	most, err := pkgevents.DecodeMaxJobSizes(raw)
	if err != nil {
		return pkg_model.MaxJobSizes{}, false, fmt.Errorf("read the maximum Job size of tenant %s: %w", tenantID, err)
	}
	return most, true, nil
}
