package postgres

import (
	"context"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/lib/pq"
)

// WorkerCheckRequestsChannel is the Postgres notification channel each
// request that a worker run its checks again notifies when it commits (the
// trigger on worker_check_requests).
const WorkerCheckRequestsChannel = "worker_check_requests"

// workerCheckRequests implements ports.WorkerCheckRequests over
// worker_check_requests, one row per worker.
type workerCheckRequests struct {
	exec workerConnectionsExecutor
}

// NewWorkerCheckRequests returns the ports.WorkerCheckRequests over
// worker_check_requests. Each call is a statement of its own.
func NewWorkerCheckRequests(exec workerConnectionsExecutor) ports.WorkerCheckRequests {
	return &workerCheckRequests{exec: exec}
}

var _ ports.WorkerCheckRequests = (*workerCheckRequests)(nil)

// Request implements ports.WorkerCheckRequests: it writes the request of a
// worker that has a lease row and is not removed, replacing an earlier one,
// which notifies WorkerCheckRequestsChannel when it commits.
func (r *workerCheckRequests) Request(ctx context.Context, id workerconn.Identity) error {
	res, err := r.exec.ExecContext(ctx, `
		INSERT INTO worker_check_requests AS q (tenant_id, worker_id, requested_at)
		SELECT c.tenant_id, c.worker_id, now()
		  FROM worker_connections c
		 WHERE c.tenant_id = $1 AND c.worker_id = $2
		   AND NOT EXISTS (SELECT 1 FROM worker_removals rm WHERE rm.tenant_id = c.tenant_id AND rm.worker_id = c.worker_id)
		ON CONFLICT (tenant_id, worker_id) DO UPDATE SET requested_at = EXCLUDED.requested_at, sent_at = NULL`,
		id.TenantID, id.WorkerID)
	if err != nil {
		return fmt.Errorf("ask worker %s/%s to run its checks: %w", id.TenantID, id.WorkerID, err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return fmt.Errorf("ask worker %s/%s to run its checks: %w", id.TenantID, id.WorkerID, ports.ErrWorkerUnknown)
	}
	return nil
}

// TakeRequests implements ports.WorkerCheckRequests: one statement marks sent
// the requests not sent of the workers whose lease instance holds at the
// epoch held names, and returns those workers. It sets only sent_at, which
// notifies nothing.
func (r *workerCheckRequests) TakeRequests(ctx context.Context, instance string, held []workerconn.Lease) ([]workerconn.Identity, error) {
	if len(held) == 0 {
		return nil, nil
	}
	tenants := make([]string, len(held))
	workers := make([]string, len(held))
	epochs := make([]int64, len(held))
	for i, l := range held {
		tenants[i], workers[i], epochs[i] = l.TenantID, l.WorkerID, epochParam(l.Epoch)
	}
	rows, err := r.exec.QueryContext(ctx, `
		UPDATE worker_check_requests q SET sent_at = now()
		  FROM unnest($2::varchar[], $3::varchar[], $4::bigint[]) AS h(tenant_id, worker_id, epoch)
		  JOIN worker_connections c ON c.tenant_id = h.tenant_id AND c.worker_id = h.worker_id
		 WHERE q.tenant_id = h.tenant_id AND q.worker_id = h.worker_id AND q.sent_at IS NULL
		   AND c.held_by_instance = $1 AND c.epoch = h.epoch
		RETURNING q.tenant_id, q.worker_id`,
		instance, pq.Array(tenants), pq.Array(workers), pq.Array(epochs))
	if err != nil {
		return nil, fmt.Errorf("take the workers' check requests: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []workerconn.Identity
	for rows.Next() {
		var id workerconn.Identity
		if err := rows.Scan(&id.TenantID, &id.WorkerID); err != nil {
			return nil, fmt.Errorf("take the workers' check requests: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("take the workers' check requests: %w", err)
	}
	return out, nil
}
