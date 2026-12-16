package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/lib/pq"
)

// inFlight binds model.InFlightStatuses as a text[] query parameter, so no
// query repeats the set as literals.
func inFlight() any { return pq.Array(model.StatusStrings(model.InFlightStatuses())) }

// admissionRepository is the Postgres adapter implementing
// repository.AdmissionRepository over admission_capacity and deployments.
type admissionRepository struct {
	exec outbox.Executor
	rows *deploymentsRepository // reconstitutes aggregates from rows
}

var _ repository.AdmissionRepository = (*admissionRepository)(nil)

// NewAdmissionRepository constructs a repository.AdmissionRepository. Pass the
// *sqlx.Tx of the claim or launch transaction, or *sqlx.DB for the
// reconciler.
func NewAdmissionRepository(exec outbox.Executor, logger *slog.Logger) repository.AdmissionRepository {
	return &admissionRepository{exec: exec, rows: &deploymentsRepository{exec: exec, logger: logger}}
}

func (r *admissionRepository) LockScope(ctx context.Context, scope string) error {
	var got string
	err := r.exec.QueryRowContext(ctx, `SELECT scope FROM admission_capacity WHERE scope = $1 FOR UPDATE`, scope).Scan(&got)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("admission scope %q has no capacity record: run the execution migrations", scope)
	}
	if err != nil {
		return fmt.Errorf("lock admission scope %q: %w", scope, err)
	}
	return nil
}

func (r *admissionRepository) HeldByTenant(ctx context.Context) (map[string]int, error) {
	var rows []struct {
		Tenant string `db:"tenant_id"`
		Held   int    `db:"held"`
	}
	// A seed load whose dependents drop holds Job capacity is left out: its Job
	// has ended, and the drop runs in its place.
	if err := r.exec.SelectContext(ctx, &rows, `
		SELECT d.tenant_id, count(*) AS held
		FROM deployments d
		WHERE d.status = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM deployments drops
		                  WHERE drops.mode = $2 AND drops.status = ANY($1)
		                    AND drops.job_params->>'drop_for' = d.id::text)
		GROUP BY d.tenant_id`, inFlight(), string(model.ModeDependentsDrop)); err != nil {
		return nil, fmt.Errorf("count the deployments each tenant holds: %w", err)
	}
	held := make(map[string]int, len(rows))
	for _, row := range rows {
		held[row.Tenant] = row.Held
	}
	return held, nil
}

// WorkerOffers reads each tenant's worker as WorkerOf picks it: removed
// workers left out, then the first by tenantWorkerOrder, whatever its offer;
// a tenant whose first worker named no capacity is left out.
func (r *admissionRepository) WorkerOffers(ctx context.Context) (map[string]int, error) {
	var rows []struct {
		Tenant   string        `db:"tenant_id"`
		Capacity sql.NullInt64 `db:"job_capacity"`
	}
	if err := r.exec.SelectContext(ctx, &rows, `
		SELECT DISTINCT ON (c.tenant_id) c.tenant_id, c.job_capacity
		FROM worker_connections c
		WHERE NOT EXISTS (SELECT 1 FROM worker_removals rm WHERE rm.tenant_id = c.tenant_id AND rm.worker_id = c.worker_id)
		ORDER BY c.tenant_id, `+tenantWorkerOrder); err != nil {
		return nil, fmt.Errorf("read the Job capacity each tenant's worker offers: %w", err)
	}
	offers := make(map[string]int, len(rows))
	for _, row := range rows {
		if row.Capacity.Valid {
			offers[row.Tenant] = int(row.Capacity.Int64)
		}
	}
	return offers, nil
}

// reserveNextQuery ranks due pending rows in four steps, all within a tenant
// first. grp_turn numbers each row within its run (production, by run_id) or
// release (candidates, by release_id). lane_turn interleaves the runs or
// releases of one lane by those turns. tenant_turn alternates the two lanes,
// the row due first going first within a turn, so a lane with many queued
// rows cannot starve the other, even when one row fits at a time, and one
// large run or release cannot starve the rest of its lane. The pick then keeps no more
// of a tenant's rows than its room ($6 by tenant of $4, $7 for a tenant $4
// does not name) and serves tenants in turn: a row ranks the Jobs its tenant
// holds ($5) plus its tenant_turn, the lowest rank first and, on a tie, the
// row due first, so a tenant with many queued rows cannot starve another. A
// production row of a fenced run (in cancelled_runs) is never due: it takes no
// Job capacity, and the fence ends it stopped. The UPDATE re-checks status
// under the row lock. The counts are bigint, so a room or a Job share beyond
// a 32-bit integer claims as any other.
const reserveNextQuery = `
	WITH rooms AS (
		SELECT * FROM unnest($4::text[], $5::bigint[], $6::bigint[]) AS r(tenant_id, held, room)
	), due AS (
		SELECT id, tenant_id, next_attempt_at,
		       CASE WHEN mode = 'production' THEN 'production' ELSE 'candidate' END AS lane,
		       CASE WHEN mode = 'production' THEN run_id::text ELSE release_id END AS grp
		FROM deployments d
		WHERE status = $2 AND next_attempt_at <= NOW()
		  AND (mode <> 'production' OR NOT EXISTS (SELECT 1 FROM cancelled_runs c WHERE c.run_id = d.run_id))
	), turns AS (
		SELECT id, tenant_id, lane, next_attempt_at,
		       row_number() OVER (PARTITION BY tenant_id, lane, grp ORDER BY next_attempt_at, id) AS grp_turn
		FROM due
	), lanes AS (
		SELECT id, tenant_id, lane, next_attempt_at,
		       row_number() OVER (PARTITION BY tenant_id, lane ORDER BY grp_turn, next_attempt_at, id) AS lane_turn
		FROM turns
	), tenants AS (
		SELECT id, tenant_id, next_attempt_at,
		       row_number() OVER (PARTITION BY tenant_id ORDER BY lane_turn, next_attempt_at, id) AS tenant_turn
		FROM lanes
	), picked AS (
		SELECT t.id
		FROM tenants t LEFT JOIN rooms r ON r.tenant_id = t.tenant_id
		WHERE t.tenant_turn <= COALESCE(r.room, $7::bigint)
		ORDER BY COALESCE(r.held, 0) + t.tenant_turn, t.next_attempt_at, t.id
		LIMIT $1
	)
	UPDATE deployments d
	SET status = $3, state_changed_at = NOW()
	FROM picked
	WHERE d.id = picked.id AND d.status = $2
	RETURNING d.id`

func (r *admissionRepository) ReserveNext(ctx context.Context, limit int, rooms model.ClaimRooms) ([]uuid.UUID, error) {
	tenants := make([]string, len(rooms.Tenants))
	held := make([]int64, len(rooms.Tenants))
	room := make([]int64, len(rooms.Tenants))
	for i, t := range rooms.Tenants {
		tenants[i], held[i], room[i] = t.Tenant, int64(t.Held), int64(t.Room)
	}
	var ids []uuid.UUID
	if err := r.exec.SelectContext(ctx, &ids, reserveNextQuery,
		limit, string(model.StatusPending), string(model.StatusReserved), pq.Array(tenants), pq.Array(held), pq.Array(room),
		rooms.Others); err != nil {
		return nil, fmt.Errorf("reserve next deployments: %w", err)
	}
	return ids, nil
}

func (r *admissionRepository) LoadReserved(ctx context.Context, id uuid.UUID) (*model.Deployment, error) {
	return r.loadLocked(ctx, id, pq.Array([]string{string(model.StatusReserved)}))
}

// loadLocked returns row id when its status is one of statuses (a bound
// text[]), locked FOR UPDATE SKIP LOCKED, or sql.ErrNoRows.
func (r *admissionRepository) loadLocked(ctx context.Context, id uuid.UUID, statuses any) (*model.Deployment, error) {
	query := `SELECT` + validationSelectColumns + ` FROM deployments WHERE id = $1 AND status = ANY($2) FOR UPDATE SKIP LOCKED`
	var rows []*deploymentRow
	if err := r.exec.SelectContext(ctx, &rows, query, id, statuses); err != nil {
		return nil, fmt.Errorf("load deployment %s: %w", id, err)
	}
	if len(rows) == 0 {
		return nil, sql.ErrNoRows
	}
	return r.rows.toAggregate(rows[0]), nil
}

func (r *admissionRepository) ReturnStaleReserved(ctx context.Context, olderThan time.Duration) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	if err := r.exec.SelectContext(ctx, &ids, `
		UPDATE deployments
		SET status = $3, state_changed_at = NOW()
		WHERE id IN (
			SELECT id FROM deployments
			WHERE status = $2 AND state_changed_at < NOW() - make_interval(secs => $1)
			FOR UPDATE SKIP LOCKED)
		RETURNING id`,
		olderThan.Seconds(), string(model.StatusReserved), string(model.StatusPending)); err != nil {
		return nil, fmt.Errorf("return stale reservations: %w", err)
	}
	return ids, nil
}
