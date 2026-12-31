package handlers

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

type fakeSchemaColumns struct {
	missing []string
	err     error
	asked   []string
}

func (f *fakeSchemaColumns) Missing(_ context.Context, want []string) ([]string, error) {
	f.asked = want
	return f.missing, f.err
}

func TestCheckSchema_PassesWhenEveryRequiredColumnExists(t *testing.T) {
	cols := &fakeSchemaColumns{}
	if err := CheckSchema(context.Background(), cols); err != nil {
		t.Fatalf("err = %v", err)
	}
	if strings.Join(cols.asked, ",") != strings.Join(RequiredColumns, ",") {
		t.Fatalf("asked for %v, want %v", cols.asked, RequiredColumns)
	}
}

func TestCheckSchema_RefusesWhileAColumnIsMissing(t *testing.T) {
	err := CheckSchema(context.Background(), &fakeSchemaColumns{missing: []string{"task_attempts.attempt"}})
	if !errors.Is(err, ErrSchemaNotReady) {
		t.Fatalf("err = %v, want ErrSchemaNotReady", err)
	}
	if !strings.Contains(err.Error(), "task_attempts.attempt") {
		t.Fatalf("err = %q, want the missing column named", err)
	}
}

func TestCheckSchema_ReadFailureIsNotAMissingSchema(t *testing.T) {
	err := CheckSchema(context.Background(), &fakeSchemaColumns{err: errors.New("connection refused")})
	if err == nil || errors.Is(err, ErrSchemaNotReady) {
		t.Fatalf("err = %v, want a read error", err)
	}
}

// run-controller refuses to start until every run table whose keys lead with tenant_id
// has the column, and the command requests table exists.
func TestCheckSchema_RequiresTheTenantColumns(t *testing.T) {
	required := map[string]bool{}
	for _, c := range RequiredColumns {
		required[c] = true
	}
	for _, c := range []string{"runs.tenant_id", "tasks.tenant_id", "task_attempts.tenant_id", "command_requests.request_id"} {
		if !required[c] {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}

// run-controller refuses to start until the schedules table has every column and the
// runs table has the slot a scheduled run records.
func TestCheckSchema_RequiresTheSchedulesColumns(t *testing.T) {
	required := map[string]bool{}
	for _, c := range RequiredColumns {
		required[c] = true
	}
	for _, c := range []string{"schedules.tenant_id", "schedules.name", "schedules.cron", "schedules.timezone",
		"schedules.description", "schedules.paused", "schedules.next_fire_at", "schedules.version",
		"schedules.updated_by", "schedules.updated_at", "runs.scheduled_for"} {
		if !required[c] {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}

// run-controller refuses to start until the seed column fingerprint exists on
// the topology's nodes and on each load a node records.
func TestCheckSchema_RequiresTheSeedColumnsHashColumns(t *testing.T) {
	required := map[string]bool{}
	for _, c := range RequiredColumns {
		required[c] = true
	}
	for _, c := range []string{"topology_nodes.seed_columns_hash", "node_materializations.seed_columns_hash"} {
		if !required[c] {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}

// run-controller refuses to start until every column the seed reload reads and
// writes exists.
func TestCheckSchema_RequiresTheSeedReloadColumns(t *testing.T) {
	required := map[string]bool{}
	for _, c := range RequiredColumns {
		required[c] = true
	}
	for _, c := range []string{"topology_nodes.materialized", "topology_nodes.full_refresh",
		"topology_nodes.resolved_relation_id", "topology_releases.bootstrap",
		"tasks.plan_reason", "tasks.dependents_check", "tasks.rebuild_seed_key",
		"task_attempts.dependents_check_findings",
		"view_outages.tenant_id", "view_outages.node_key", "view_outages.state", "view_outages.since",
		"view_outages.seed_key", "view_outages.run_id"} {
		if !required[c] {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}

// run-controller refuses to start until the column that stores each attempt's
// timeout exists, since every dispatch writes it.
func TestCheckSchema_RequiresTheAttemptsTimeoutColumn(t *testing.T) {
	if !slices.Contains(RequiredColumns, "task_attempts.timeout_seconds") {
		t.Error("RequiredColumns lacks task_attempts.timeout_seconds")
	}
}

// run-controller refuses to start until the table of the attempts' node
// telemetry exists, since every dispatch writes a row of it.
func TestCheckSchema_RequiresTheAttemptTelemetryColumns(t *testing.T) {
	for _, c := range []string{"attempt_telemetry.task_ready_at", "attempt_telemetry.job_created_at",
		"attempt_telemetry.pod_has_machine_at", "attempt_telemetry.pod_name", "attempt_telemetry.machine_name",
		"attempt_telemetry.memory_limit_bytes"} {
		if !slices.Contains(RequiredColumns, c) {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}

// run-controller refuses to start until the table of the attempts' query lists
// exists, since the report of an attempt's end writes it.
func TestCheckSchema_RequiresTheQueryListsTable(t *testing.T) {
	if !slices.Contains(RequiredColumns, "attempt_queries.list_index") {
		t.Error("RequiredColumns lacks attempt_queries.list_index")
	}
}

// run-controller refuses to start until the column that stores how a Python node
// writes its table exists, since every promoted release writes it.
func TestCheckSchema_RequiresTheModeTypeColumn(t *testing.T) {
	if !slices.Contains(RequiredColumns, "topology_nodes.mode_type") {
		t.Error("RequiredColumns lacks topology_nodes.mode_type")
	}
}

// run-controller refuses to start until the columns that store the memory and
// the CPU a node asks for exist, since every promoted release writes them.
func TestCheckSchema_RequiresTheAskedSizeColumns(t *testing.T) {
	for _, c := range []string{"topology_nodes.memory_bytes", "topology_nodes.cpu_millicores"} {
		if !slices.Contains(RequiredColumns, c) {
			t.Errorf("RequiredColumns lacks %s", c)
		}
	}
}
