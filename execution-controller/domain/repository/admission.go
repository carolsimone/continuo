package repository

import (
	"context"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/google/uuid"
)

// AdmissionRepository admits deployments within Job capacity and finds the
// reservations whose launch was lost. LockScope, HeldByTenant, WorkerOffers
// and ReserveNext run in one transaction the caller holds: LockScope
// serialises every claimer of the scope until that transaction ends, so the
// counts stay true until the reservation commits.
type AdmissionRepository interface {
	// LockScope locks scope's capacity record for the rest of the transaction.
	// It fails when the record does not exist.
	LockScope(ctx context.Context, scope string) error
	// HeldByTenant counts, by tenant, the deployments holding Job capacity
	// (reserved, starting, running, terminating), but for a seed load whose
	// dependents drop holds Job capacity: the drop runs in its place, so the two
	// count as one Job. A tenant that holds none is left out.
	HeldByTenant(ctx context.Context) (map[string]int, error)
	// WorkerOffers returns, by tenant, the Job capacity its worker offered in
	// the Hello of the connection that last took its lease, for the worker a
	// launch hands the tenant's work to (WorkerIntentRepository.WorkerOf). A
	// tenant with no worker, or whose worker named no capacity, is left out.
	WorkerOffers(ctx context.Context) (map[string]int, error)
	// ReserveNext moves up to limit due pending deployments to reserved, no
	// more of a tenant than rooms gives it, and returns their ids. Within a
	// tenant, production and candidate deployments alternate, the earliest due
	// first within a turn; within production, runs (run_id) take turns, and
	// within candidates, releases (release_id) take turns; within one run or
	// release the earliest due goes first. Tenants take turns by the Jobs each
	// holds: a tenant's k-th row in that order ranks its held Jobs plus k, the
	// lowest rank goes first, and a tie goes to the row due first.
	ReserveNext(ctx context.Context, limit int, rooms model.ClaimRooms) ([]uuid.UUID, error)
	// LoadReserved returns the reserved deployment id, locked for the rest of
	// the transaction, or sql.ErrNoRows when it is not reserved or another
	// transaction holds it.
	LoadReserved(ctx context.Context, id uuid.UUID) (*model.Deployment, error)
	// ReturnStaleReserved moves deployments reserved for longer than olderThan
	// back to pending and returns their ids. A reservation that old lost the
	// dispatcher that took it; returning it frees its Job capacity, and the claim
	// re-admits it in fair order. A reservation a launcher holds is skipped.
	ReturnStaleReserved(ctx context.Context, olderThan time.Duration) ([]uuid.UUID, error)
}
