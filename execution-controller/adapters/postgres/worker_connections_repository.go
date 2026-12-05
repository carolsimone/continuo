package postgres

import (
	"context"
	"database/sql"
	"errors"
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
	// A removed worker's row yields nothing to insert, so the statement
	// neither inserts nor updates, and returns no row.
	err := r.exec.QueryRowContext(ctx, `
		INSERT INTO worker_connections AS w (tenant_id, worker_id, held_by_instance, epoch, connected_since,
		                                     disconnected_since, from_address, valid_until, ready, failed_check)
		SELECT $1::varchar, $2::varchar, $3::text, 1, now(), NULL::timestamptz, NULLIF($4::text, ''),
		       now() + make_interval(secs => $5), $6::boolean, NULLIF($7::text, '')
		 WHERE NOT EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = $1::varchar AND r.worker_id = $2::varchar)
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
	if errors.Is(err, sql.ErrNoRows) {
		return workerconn.Lease{}, time.Time{}, fmt.Errorf("take the lease of worker %s/%s: %w", t.TenantID, t.WorkerID, workerconn.ErrWorkerRemoved)
	}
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

func (r *workerConnectionRepository) Renew(ctx context.Context, instance string, held []workerconn.Lease, validFor time.Duration) (time.Time, []workerconn.LostLease, error) {
	tenants := make([]string, len(held))
	workers := make([]string, len(held))
	epochs := make([]int64, len(held))
	for i, l := range held {
		tenants[i], workers[i], epochs[i] = l.TenantID, l.WorkerID, epochParam(l.Epoch)
	}
	// One row always comes back: the database's time, and the position in
	// held of each lease the update did not renew, with whether its worker was
	// removed.
	var dbNow time.Time
	var lostAt []int64
	var lostRemoved []bool
	err := r.exec.QueryRowContext(ctx, `
		WITH h AS (
		    SELECT * FROM unnest($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY AS h(tenant_id, worker_id, epoch, at)
		), renewed AS (
		    UPDATE worker_connections w
		       SET valid_until = now() + make_interval(secs => $5)
		      FROM h
		     WHERE w.tenant_id = h.tenant_id AND w.worker_id = h.worker_id AND w.epoch = h.epoch
		       AND w.held_by_instance = $1
		       AND NOT EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = w.tenant_id AND r.worker_id = w.worker_id)
		    RETURNING h.at
		), lost AS (
		    SELECT h.at,
		           EXISTS (SELECT 1 FROM worker_removals r WHERE r.tenant_id = h.tenant_id AND r.worker_id = h.worker_id) AS removed
		      FROM h
		     WHERE h.at NOT IN (SELECT at FROM renewed)
		)
		SELECT now(), coalesce(array_agg(at), '{}'), coalesce(array_agg(removed), '{}') FROM lost`,
		instance, pq.Array(tenants), pq.Array(workers), pq.Array(epochs), validFor.Seconds(),
	).Scan(&dbNow, pq.Array(&lostAt), pq.Array(&lostRemoved))
	if err != nil {
		return time.Time{}, nil, fmt.Errorf("renew the %d worker leases of instance %s: %w", len(held), instance, err)
	}
	lost := make([]workerconn.LostLease, 0, len(lostAt))
	for i, at := range lostAt {
		if at < 1 || at > int64(len(held)) || i >= len(lostRemoved) {
			return time.Time{}, nil, fmt.Errorf("renew the worker leases of instance %s: the statement named lease %d of %d", instance, at, len(held))
		}
		loss := workerconn.LossTaken
		if lostRemoved[i] {
			loss = workerconn.LossRemoved
		}
		lost = append(lost, workerconn.LostLease{Lease: held[at-1], Loss: loss})
	}
	return dbNow, lost, nil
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

func (r *workerConnectionRepository) CountTakeover(ctx context.Context, id workerconn.Identity) (workerconn.Holder, error) {
	var instance, from sql.NullString
	var epoch int64
	err := r.exec.QueryRowContext(ctx, `
		UPDATE worker_connections SET takeovers = takeovers + 1
		 WHERE tenant_id = $1 AND worker_id = $2
		RETURNING held_by_instance, from_address, epoch`,
		id.TenantID, id.WorkerID).Scan(&instance, &from, &epoch)
	if err != nil {
		return workerconn.Holder{}, fmt.Errorf("count a takeover of worker %s/%s: %w", id.TenantID, id.WorkerID, err)
	}
	return workerconn.Holder{Instance: instance.String, FromAddress: from.String, Epoch: uint64(max(epoch, 0))}, nil //nolint:gosec // G115: clamped non-negative
}

func (r *workerConnectionRepository) Removed(ctx context.Context, id workerconn.Identity) (bool, error) {
	var removed bool
	err := r.exec.QueryRowContext(ctx, `
		SELECT EXISTS (SELECT 1 FROM worker_removals WHERE tenant_id = $1 AND worker_id = $2)`,
		id.TenantID, id.WorkerID).Scan(&removed)
	if err != nil {
		return false, fmt.Errorf("read whether worker %s/%s was removed: %w", id.TenantID, id.WorkerID, err)
	}
	return removed, nil
}
