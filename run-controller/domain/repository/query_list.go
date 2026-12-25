package repository

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/run-controller/domain/projection"
)

// ErrAttemptNotFound is returned by a read of one attempt the tenant does not
// have. Another tenant's attempt is an attempt the tenant does not have.
var ErrAttemptNotFound = errors.New("attempt not found")

// QueryListReader reads the query list of an attempt for display.
type QueryListReader interface {
	// GetAttemptQueries returns the query list of attempt number attempt of the
	// tenant's task taskID, or ErrAttemptNotFound.
	GetAttemptQueries(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int32) (projection.AttemptQueries, error)
}

// QueryListRepository deletes the query lists of attempts, whatever their
// tenant. A list is stored with the end of its attempt
// (run.TaskCollection.SaveAttempt).
type QueryListRepository interface {
	// DeleteStoredBefore deletes up to limit of the query lists stored before
	// storedBefore, the oldest first, and returns how many it deleted. The
	// attempt of a deleted list keeps its numbers and the totals of its queries,
	// and is marked as one whose list was deleted.
	DeleteStoredBefore(ctx context.Context, storedBefore time.Time, limit int) (int64, error)
}
