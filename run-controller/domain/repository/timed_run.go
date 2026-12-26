package repository

import (
	"context"

	"github.com/carolsimone/continuo/run-controller/domain/projection"
)

// TimedRunReader reads the runs of a schedule with what their nodes' time is worked
// out from.
type TimedRunReader interface {
	// ListTimedRuns returns the newest limit completed runs of the tenant's schedule
	// scheduleName that run its nodes, newest first, each with every task and the
	// moments of every attempt. A run that only tests, or that builds, does other
	// work with the same nodes and is left out.
	ListTimedRuns(ctx context.Context, tenantID, scheduleName string, limit int) ([]projection.TimedRun, error)
}
