package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// workerLease is the default tenant's worker's row in execution-controller's
// worker_connections, its lease.
type workerLease struct {
	HeldBy            sql.NullString `db:"held_by_instance"`
	Epoch             int64          `db:"epoch"`
	ValidUntilFuture  bool           `db:"valid_until_future"`
	ValidUntilNull    bool           `db:"valid_until_null"`
	DisconnectedSince sql.NullTime   `db:"disconnected_since"`
	// ClockOffsetKnown is true once the connection stored the worker's clock
	// offset, from its Hello or from its first check results.
	ClockOffsetKnown bool `db:"clock_offset_known"`
	// DoneUpTo is the worker's "done up to" execution-controller saved.
	DoneUpTo int64 `db:"done_up_to"`
	// Ready is the readiness the worker reported on its current or last
	// connection, and FailedCheck the first check that keeps it from work.
	Ready       bool   `db:"ready"`
	FailedCheck string `db:"failed_check"`
}

func (l workerLease) String() string {
	return fmt.Sprintf("held_by=%q epoch=%d valid_until_future=%t valid_until_null=%t disconnected_since_set=%t clock_offset_known=%t done_up_to=%d ready=%t failed_check=%q",
		l.HeldBy.String, l.Epoch, l.ValidUntilFuture, l.ValidUntilNull, l.DisconnectedSince.Valid, l.ClockOffsetKnown, l.DoneUpTo,
		l.Ready, l.FailedCheck)
}

func readWorkerLease(ctx context.Context, clients *testClients) (workerLease, error) {
	var l workerLease
	err := clients.executionDB.GetContext(ctx, &l, `
		SELECT held_by_instance, epoch, coalesce(valid_until > now(), false) AS valid_until_future,
		       valid_until IS NULL AS valid_until_null, disconnected_since,
		       clock_offset_seconds IS NOT NULL AS clock_offset_known, done_up_to, ready, coalesce(failed_check, '') AS failed_check
		  FROM worker_connections WHERE tenant_id = 'default' AND worker_id = 'worker'`)
	if errors.Is(err, sql.ErrNoRows) {
		return workerLease{}, nil
	}
	return l, err
}
