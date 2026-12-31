package repository

import (
	"context"

	"github.com/carolsimone/continuo/run-controller/domain/projection"
)

// TimedRunReader reads the times a schedule got to its end, with what the time of its
// nodes is worked out from.
type TimedRunReader interface {
	// ListTimedRuns returns the last limit times the tenant's schedule scheduleName got
	// to its end, the newest first: each is the run in which it did, with the earlier
	// runs that one continues.
	//
	// A task counts for the schedule when its node belongs to the schedule in the
	// release of the run, or when its node is a dbt seed, which the nodes of the
	// schedule read. Every other task builds a node outside the schedule, such as a view
	// below a table the run created again, and is left out. When the release of the run
	// is not stored, nothing says which schedule a node belongs to, and every task
	// counts.
	//
	// The schedule got to its end in a completed run when every task that counts for it
	// succeeded, one the run inherited included, and there is at least one. So the run
	// itself can have failed, at a view outside the schedule. A run that continues one
	// in which the schedule had already got to its end, straight or through others, is
	// not listed. Nor is a run that only tests, or that builds, as it does other work
	// with the same nodes.
	ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error)
}
