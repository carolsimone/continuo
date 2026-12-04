package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/lib/pq"
)

// workerConnectionsExecutor is the subset of *sqlx.DB the repository uses.
type workerConnectionsExecutor interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

type workerConnectionRepository struct {
	exec workerConnectionsExecutor
}

// NewWorkerConnectionRepository returns the repository.WorkerConnectionRepository
// over worker_connections. Each call is a statement of its own.
func NewWorkerConnectionRepository(exec workerConnectionsExecutor) repository.WorkerConnectionRepository {
	return &workerConnectionRepository{exec: exec}
}

var _ repository.WorkerConnectionRepository = (*workerConnectionRepository)(nil)

func (r *workerConnectionRepository) Take(ctx context.Context, t workerconn.Taking, validFor time.Duration) (workerconn.Lease, time.Time, error) {
	var epoch, doneUpTo int64
	var dbNow time.Time
	err := r.exec.QueryRowContext(ctx, `
		INSERT INTO worker_connections AS w (tenant_id, worker_id, held_by_instance, epoch, connected_since,
		                                     disconnected_since, from_address, valid_until, ready, failed_check)
		VALUES ($1, $2, $3, 1, now(), NULL, NULLIF($4, ''), now() + make_interval(secs => $5), $6, NULLIF($7, ''))
		ON CONFLICT (tenant_id, worker_id) DO UPDATE SET
		    held_by_instance   = EXCLUDED.held_by_instance,
		    epoch              = w.epoch + 1,
		    connected_since    = now(),
		    disconnected_since = NULL,
		    from_address       = EXCLUDED.from_address,
		    valid_until        = EXCLUDED.valid_until,
		    ready              = EXCLUDED.ready,
		    failed_check       = EXCLUDED.failed_check
		RETURNING w.epoch, w.done_up_to, now()`,
		t.TenantID, t.WorkerID, t.Instance, t.FromAddress, validFor.Seconds(), t.Ready, t.FailedCheck,
	).Scan(&epoch, &doneUpTo, &dbNow)
	if err != nil {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("take the lease of worker %s/%s: %w", t.TenantID, t.WorkerID, err)
	}
	if epoch < 0 || doneUpTo < 0 {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("the lease of worker %s/%s holds a negative epoch or done_up_to", t.TenantID, t.WorkerID)
	}
	return workerconn.Lease{Identity: t.Identity, Epoch: uint64(epoch), DoneUpTo: uint64(doneUpTo)}, dbNow, nil //nolint:gosec // G115: both checked non-negative above
}

// epochParam returns a lease's epoch as the bigint the column stores. An epoch
// is raised by one per connection from 0, so it never nears the bigint's
// limit; one above it is clamped and then matches no row.
func epochParam(epoch uint64) int64 {
	if epoch > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(epoch) //nolint:gosec // G115: bounds-checked above
}

func (r *workerConnectionRepository) Renew(ctx context.Context, instance string, held []workerconn.Lease, validFor time.Duration) (time.Time, error) {
	tenants := make([]string, len(held))
	workers := make([]string, len(held))
	epochs := make([]int64, len(held))
	for i, l := range held {
		tenants[i], workers[i], epochs[i] = l.TenantID, l.WorkerID, epochParam(l.Epoch)
	}
	var dbNow time.Time
	err := r.exec.QueryRowContext(ctx, `
		WITH renewed AS (
		    UPDATE worker_connections w
		       SET valid_until = now() + make_interval(secs => $5)
		      FROM unnest($2::text[], $3::text[], $4::bigint[]) AS h(tenant_id, worker_id, epoch)
		     WHERE w.tenant_id = h.tenant_id AND w.worker_id = h.worker_id AND w.epoch = h.epoch
		       AND w.held_by_instance = $1
		    RETURNING 1
		)
		SELECT now() FROM (SELECT count(*) FROM renewed) AS done`,
		instance, pq.Array(tenants), pq.Array(workers), pq.Array(epochs), validFor.Seconds(),
	).Scan(&dbNow)
	if err != nil {
		return time.Time{}, fmt.Errorf("renew the %d worker leases of instance %s: %w", len(held), instance, err)
	}
	return dbNow, nil
}

func (r *workerConnectionRepository) Release(ctx context.Context, instance string, l workerconn.Lease) error {
	_, err := r.exec.ExecContext(ctx, `
		UPDATE worker_connections
		   SET held_by_instance = NULL, valid_until = NULL, disconnected_since = now()
		 WHERE tenant_id = $1 AND worker_id = $2 AND epoch = $3 AND held_by_instance = $4`,
		l.TenantID, l.WorkerID, epochParam(l.Epoch), instance)
	if err != nil {
		return fmt.Errorf("release the lease of worker %s/%s: %w", l.TenantID, l.WorkerID, err)
	}
	return nil
}
