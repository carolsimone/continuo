package postgres

import (
	"time"

	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// attemptTelemetryColumns select what an attempt keeps of its node telemetry,
// and attemptTelemetryJoin joins it, as k, to the attempt a names with its
// tenant_id, task_id and attempt. An attempt that keeps none has no row in
// attempt_telemetry.
const (
	attemptTelemetryColumns = `k.task_id IS NOT NULL AS keeps_telemetry, k.task_ready_at, k.job_created_at, k.pod_has_machine_at,
		       COALESCE(k.pod_name, '') AS pod_name, COALESCE(k.machine_name, '') AS machine_name`
	attemptTelemetryJoin = `LEFT JOIN attempt_telemetry k
		       ON k.tenant_id = a.tenant_id AND k.task_id = a.task_id AND k.attempt = a.attempt`
)

// attemptTelemetryRow scans attemptTelemetryColumns.
type attemptTelemetryRow struct {
	KeepsTelemetry  bool       `db:"keeps_telemetry"`
	TaskReadyAt     *time.Time `db:"task_ready_at"`
	JobCreatedAt    *time.Time `db:"job_created_at"`
	PodHasMachineAt *time.Time `db:"pod_has_machine_at"`
	PodName         string     `db:"pod_name"`
	MachineName     string     `db:"machine_name"`
}

// telemetry is the node telemetry the row holds; nil on an attempt that keeps
// none.
func (r attemptTelemetryRow) telemetry() *run.AttemptTelemetry {
	if !r.KeepsTelemetry {
		return nil
	}
	return &run.AttemptTelemetry{TaskReadyAt: r.TaskReadyAt, JobCreatedAt: r.JobCreatedAt, PodHasMachineAt: r.PodHasMachineAt,
		PodName: r.PodName, MachineName: r.MachineName}
}
