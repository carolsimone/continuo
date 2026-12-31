package handlers

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/carolsimone/continuo/run-controller/service/ports"
)

// RequiredColumns are the columns run-controller's code reads that a run-controller database not
// yet migrated lacks: the per-attempt rows (task_attempts), the attempt counter
// on tasks, the timeout, the memory and CPU and the mode type a release stores for each node, why a run
// failed when no task of it failed, when a stop was requested of an attempt,
// the node leases and the wait for one, and the tenant of each run, task and
// attempt, the command requests that make a command run once per request id,
// the schedules table with the slot a scheduled run records, and the column
// fingerprint of each seed a release stores and each load records, and the
// seed reload's columns: each node's materialization, full_refresh setting and
// resolved relation, a release's bootstrap flag, a task's plan reason, seed
// dependents check and the node it rebuilds after, an attempt's dependents check findings, the
// timeout each attempt stores at its dispatch, the view_outages table, and the
// attempt_telemetry and attempt_queries tables, what an attempt keeps of its node
// telemetry. A migration applies whole, so a column also stands for what else its
// migration adds: task_attempts.stop_requested_at for the cancelling, stopping
// and stopped statuses, the node lease columns for node_leases' release trigger
// and the values tasks.wait_reason accepts, the tenant columns for the keys that
// lead with tenant_id, command_requests.request_id for the command requests
// table, runs.scheduled_for for the index that allows one run per schedule slot,
// and attempt_queries.list_index for the rest of that table and for the columns of
// attempt_telemetry that hold what the attempt's pod told.
var RequiredColumns = []string{"task_attempts.attempt", "tasks.attempt", "topology_nodes.timeout_seconds",
	"topology_nodes.memory_bytes", "topology_nodes.cpu_millicores", "topology_nodes.mode_type",
	"runs.failure_reason", "task_attempts.stop_requested_at",
	"node_leases.node_key", "tasks.wait_reason", "tasks.lease_wait_since",
	"runs.tenant_id", "tasks.tenant_id", "task_attempts.tenant_id",
	"command_requests.request_id",
	"schedules.tenant_id", "schedules.name", "schedules.cron", "schedules.timezone", "schedules.description",
	"schedules.paused", "schedules.next_fire_at", "schedules.version", "schedules.updated_by", "schedules.updated_at",
	"runs.scheduled_for",
	"topology_nodes.seed_columns_hash", "node_materializations.seed_columns_hash",
	"topology_nodes.materialized", "topology_nodes.full_refresh", "topology_nodes.resolved_relation_id",
	"topology_releases.bootstrap",
	"tasks.plan_reason", "tasks.dependents_check", "tasks.rebuild_seed_key", "tasks.overrides_full_refresh_setting",
	"task_attempts.dependents_check_findings", "task_attempts.timeout_seconds",
	"view_outages.tenant_id", "view_outages.node_key", "view_outages.state", "view_outages.since",
	"view_outages.seed_key", "view_outages.run_id",
	"attempt_telemetry.task_ready_at", "attempt_telemetry.job_created_at", "attempt_telemetry.pod_has_machine_at",
	"attempt_telemetry.pod_name", "attempt_telemetry.machine_name", "attempt_queries.list_index",
	"attempt_telemetry.memory_limit_bytes"}

// ErrSchemaNotReady reports a run-controller database that lacks a column the running
// code reads.
var ErrSchemaNotReady = errors.New("the run-controller database is not migrated")

// CheckSchema returns ErrSchemaNotReady, naming each missing column, until
// every required column exists. With the bundled Postgres a new pod can start
// before the migration Job has applied; refusing to start until then keeps the
// code off a schema it cannot use.
func CheckSchema(ctx context.Context, cols ports.SchemaColumns) error {
	missing, err := cols.Missing(ctx, RequiredColumns)
	if err != nil {
		return fmt.Errorf("read the run-controller database schema: %w", err)
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s absent; run-controller starts once the run-controller database migration "+
		"(the chart's db-init-migrate Job) has applied it", ErrSchemaNotReady, strings.Join(missing, ", "))
}
