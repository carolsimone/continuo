package postgres

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/run-controller/domain/aggregate/run"
)

// attemptTelemetryColumns select what an attempt keeps of its node telemetry,
// without its query list, and attemptTelemetryJoin joins it, as k, to the attempt
// a names with its tenant_id, task_id and attempt. An attempt that keeps none has
// no row in attempt_telemetry.
const (
	attemptTelemetryColumns = `k.task_id IS NOT NULL AS keeps_telemetry, k.task_ready_at, k.job_created_at, k.pod_has_machine_at,
		       COALESCE(k.pod_name, '') AS pod_name, COALESCE(k.machine_name, '') AS machine_name, k.memory_limit_bytes,
		       k.main_container_started_at, k.code_started_at, k.runtime_exited_at,
		       k.cpu_time_seconds, k.memory_peak_bytes, k.runtime_start_seconds, k.warehouse_time_seconds, k.runtime_work_seconds,
		       k.query_totals`
	attemptTelemetryJoin = `LEFT JOIN attempt_telemetry k
		       ON k.tenant_id = a.tenant_id AND k.task_id = a.task_id AND k.attempt = a.attempt`
)

// attemptTelemetryRow scans attemptTelemetryColumns.
type attemptTelemetryRow struct {
	KeepsTelemetry         bool       `db:"keeps_telemetry"`
	TaskReadyAt            *time.Time `db:"task_ready_at"`
	JobCreatedAt           *time.Time `db:"job_created_at"`
	PodHasMachineAt        *time.Time `db:"pod_has_machine_at"`
	PodName                string     `db:"pod_name"`
	MachineName            string     `db:"machine_name"`
	MemoryLimitBytes       *int64     `db:"memory_limit_bytes"`
	MainContainerStartedAt *time.Time `db:"main_container_started_at"`
	CodeStartedAt          *time.Time `db:"code_started_at"`
	RuntimeExitedAt        *time.Time `db:"runtime_exited_at"`
	measuredColumns
}

// telemetry is the node telemetry the row holds; nil on an attempt that keeps
// none. It fails on stored totals it cannot decode.
func (r attemptTelemetryRow) telemetry() (*run.AttemptTelemetry, error) {
	if !r.KeepsTelemetry {
		return nil, nil
	}
	measured, err := r.measured()
	if err != nil {
		return nil, err
	}
	return &run.AttemptTelemetry{TaskReadyAt: r.TaskReadyAt, JobCreatedAt: r.JobCreatedAt, PodHasMachineAt: r.PodHasMachineAt,
		PodName: r.PodName, MachineName: r.MachineName, MemoryLimitBytes: r.MemoryLimitBytes,
		MainContainerStartedAt: r.MainContainerStartedAt, CodeStartedAt: r.CodeStartedAt, RuntimeExitedAt: r.RuntimeExitedAt,
		Measured: measured}, nil
}

// measuredColumns are the columns of attempt_telemetry that hold what an
// attempt's node telemetry adds up to, but for its query list: its numbers, NULL
// for one that is missing, and QueryTotals, the JSON of a list of
// pkgevents.QueryTotals as text, NULL when there are none.
type measuredColumns struct {
	CPUTimeSeconds       *float64 `db:"cpu_time_seconds"`
	MemoryPeakBytes      *int64   `db:"memory_peak_bytes"`
	RuntimeStartSeconds  *float64 `db:"runtime_start_seconds"`
	WarehouseTimeSeconds *float64 `db:"warehouse_time_seconds"`
	RuntimeWorkSeconds   *float64 `db:"runtime_work_seconds"`
	QueryTotals          *string  `db:"query_totals"`
}

// measuredColumnsOf renders t for its columns through pkgevents.NodeTelemetry,
// the shape a report carries it in.
func measuredColumnsOf(t model.NodeTelemetry) (measuredColumns, error) {
	told := pkgevents.NodeTelemetryOf(&t)
	c := measuredColumns{CPUTimeSeconds: told.CPUTimeSeconds, MemoryPeakBytes: told.MemoryPeakBytes, RuntimeStartSeconds: told.RuntimeStartSeconds,
		WarehouseTimeSeconds: told.WarehouseTimeSeconds, RuntimeWorkSeconds: told.RuntimeWorkSeconds}
	if len(told.QueryTotals) > 0 {
		b, err := json.Marshal(told.QueryTotals)
		if err != nil {
			return measuredColumns{}, fmt.Errorf("encode the query totals: %w", err)
		}
		c.QueryTotals = new(string(b))
	}
	return c, nil
}

// measured reads the columns back through pkgevents.NodeTelemetry.
func (c measuredColumns) measured() (model.NodeTelemetry, error) {
	told := pkgevents.NodeTelemetry{CPUTimeSeconds: c.CPUTimeSeconds, MemoryPeakBytes: c.MemoryPeakBytes, RuntimeStartSeconds: c.RuntimeStartSeconds,
		WarehouseTimeSeconds: c.WarehouseTimeSeconds, RuntimeWorkSeconds: c.RuntimeWorkSeconds}
	if c.QueryTotals != nil {
		if err := json.Unmarshal([]byte(*c.QueryTotals), &told.QueryTotals); err != nil {
			return model.NodeTelemetry{}, fmt.Errorf("decode stored query totals: %w", err)
		}
	}
	return *told.ToDomain(), nil
}
