package handlers

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
)

// RequiredColumns are the columns execution-controller's code reads that an
// execution database not yet migrated lacks: what each attempt showed
// (deployments.facts), which attempt a deployment runs, the report last
// emitted for it, the run a deployment belongs to, the tenant it was dispatched
// under, the guard table keyed by cancelled run, the workers' leases with
// their takeovers, versions, clock offsets and renewals, the deny list of
// removed workers, the workers' disconnects, refusals and offline spells, the
// attempts handed to a worker with their exit records, and the workers'
// intents with the last number each worker was given and where each file a
// Run's recipe names is kept, the Job capacity each worker offered, the
// tenant of each release check whose leg result was emitted, each worker's
// check results, the requests that a worker run its checks again, the maximum
// Job size each worker told, and the protocol version spoken with each worker.
var RequiredColumns = []string{"deployments.facts", "deployments.attempt", "deployments.last_report", "deployments.run_id",
	"deployments.tenant_id", "cancelled_runs.run_id", "worker_connections.epoch", "worker_connections.takeovers",
	"worker_connections.version", "worker_connections.clock_offset_seconds", "worker_connections.renewed_at",
	"worker_removals.worker_id", "worker_disconnects.reason", "worker_refusals.rule", "worker_offline_spells.upper_bound",
	"deployments.worker_id", "deployments.start_by", "deployments.exit_ending", "deployments.exit_digest",
	"worker_connections.last_intent", "worker_intents.number", "worker_intents.files", "worker_connections.job_capacity",
	"validation_aggregates.tenant_id", "worker_connections.checks", "worker_check_requests.requested_at",
	"worker_connections.max_job_sizes", "worker_connections.protocol_version"}

// ErrSchemaNotReady reports an execution database that lacks a column the
// running code reads.
var ErrSchemaNotReady = errors.New("the execution database is not migrated")

// CheckSchema returns ErrSchemaNotReady, naming each missing column, until
// every required column exists. With the bundled Postgres a new pod can start
// before the migration Job has applied; refusing to start until then keeps the
// code off a schema it cannot use.
func CheckSchema(ctx context.Context, cols ports.SchemaColumns) error {
	missing, err := cols.Missing(ctx, RequiredColumns)
	if err != nil {
		return fmt.Errorf("read the execution database schema: %w", err)
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s absent; execution-controller starts once the execution database migration "+
		"(the chart's db-init-migrate Job) has applied it", ErrSchemaNotReady, strings.Join(missing, ", "))
}
