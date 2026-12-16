package repository

import (
	"context"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/run-controller/domain/failuretext"
)

// FailureTextRepository finds and removes the failure text run-controller
// keeps of a tenant's attempts, for the failed-log erasure: each attempt's
// failure message and the addresses of its log and its result block. An
// attempt holds failure text when any of the three
// is set and not empty. Every method reads or writes the tenant it names
// alone. EraseTenantBatch and EraseAttempts run inside the unit of work's
// transaction and refuse to run outside one; the reads run in the
// transaction when one is open.
type FailureTextRepository interface {
	// UnendedRuns returns up to limit of the tenant's runs that have not
	// ended (pending, running or cancelling), the oldest first.
	UnendedRuns(ctx context.Context, tenantID string, limit int) ([]uuid.UUID, error)

	// CountHoldingFailureText counts the tenant's attempts that hold failure
	// text.
	CountHoldingFailureText(ctx context.Context, tenantID string) (int64, error)

	// EraseTenantBatch removes the failure text of up to limit of the
	// tenant's attempts that hold some, and returns how many it changed: 0
	// once none holds any. It waits for an attempt another transaction holds.
	EraseTenantBatch(ctx context.Context, tenantID string, limit int) (int64, error)

	// FindAttempts returns the tenant's attempts among refs, each with its
	// status and whether it holds failure text, ordered by
	// failuretext.AttemptRef.Compare. A ref the tenant holds no attempt for is
	// left out.
	FindAttempts(ctx context.Context, tenantID string, refs []failuretext.AttemptRef) ([]failuretext.AttemptState, error)

	// EraseAttempts removes the failure text of the tenant's attempts among
	// refs and returns how many of them held some.
	EraseAttempts(ctx context.Context, tenantID string, refs []failuretext.AttemptRef) (int64, error)
}
