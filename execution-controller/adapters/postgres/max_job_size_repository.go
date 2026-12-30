package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
)

type maxJobSizeRepository struct {
	exec workerConnectionsExecutor
}

// NewMaxJobSizeRepository returns the repository.MaxJobSizeRepository over
// worker_connections. max_job_sizes holds the document
// events.EncodeMaxJobSizes writes.
func NewMaxJobSizeRepository(exec workerConnectionsExecutor) repository.MaxJobSizeRepository {
	return &maxJobSizeRepository{exec: exec}
}

var _ repository.MaxJobSizeRepository = (*maxJobSizeRepository)(nil)

func (r *maxJobSizeRepository) Store(ctx context.Context, instance string, l workerconn.Lease, most pkgmodel.MaxJobSizes) (time.Time, bool, error) {
	// greatest skips the NULL of a worker that told none before, and keeps the
	// time moving forward when the database's clock was set back.
	var toldAt time.Time
	err := r.exec.QueryRowContext(ctx, `
		UPDATE worker_connections
		   SET max_job_sizes = $5::jsonb,
		       max_job_sizes_told_at = greatest(clock_timestamp(), max_job_sizes_told_at + interval '1 microsecond')
		 WHERE tenant_id = $1 AND worker_id = $2 AND epoch = $3 AND held_by_instance = $4
		RETURNING max_job_sizes_told_at`,
		l.TenantID, l.WorkerID, epochParam(l.Epoch), instance, string(pkgevents.EncodeMaxJobSizes(most))).Scan(&toldAt)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("store the maximum Job size of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return toldAt, true, nil
}
