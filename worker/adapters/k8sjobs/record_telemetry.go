package k8sjobs

import (
	"encoding/json"
	"fmt"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
)

// telemetryJSON is the JSON form of the node telemetry in a sealed record
// (attempt.Record.Telemetry, NodeTelemetry, ClockOffset and Runtime). A part that is
// missing is left out, and every length of time is in microseconds.
type telemetryJSON struct {
	JobCreatedAt           time.Time    `json:"job_created_at,omitzero"`
	PodHasMachineAt        time.Time    `json:"pod_has_machine_at,omitzero"`
	PodName                string       `json:"pod_name,omitempty"`
	MachineName            string       `json:"machine_name,omitempty"`
	MemoryLimit            int64        `json:"memory_limit_bytes,omitempty"`
	MainContainerStartedAt time.Time    `json:"main_container_started_at,omitzero"`
	CodeStartedAt          time.Time    `json:"code_started_at,omitzero"`
	RuntimeExitedAt        time.Time    `json:"runtime_exited_at,omitzero"`
	ClockOffset            *int64       `json:"clock_offset_us,omitempty"`
	Runtime                string       `json:"runtime,omitempty"`
	CPUTime                *int64       `json:"cpu_time_us,omitempty"`
	MemoryPeak             *int64       `json:"memory_peak_bytes,omitempty"`
	RuntimeStart           *int64       `json:"runtime_start_us,omitempty"`
	WarehouseTime          *int64       `json:"warehouse_time_us,omitempty"`
	RuntimeWork            *int64       `json:"runtime_work_us,omitempty"`
	Totals                 []totalsJSON `json:"query_totals,omitempty"`
	Queries                []queryJSON  `json:"queries,omitempty"`
}

func telemetryToJSON(r attempt.Record) telemetryJSON {
	t, n := r.Telemetry, r.NodeTelemetry
	out := telemetryJSON{JobCreatedAt: t.JobCreatedAt.UTC(), PodHasMachineAt: t.PodHasMachineAt.UTC(), PodName: t.PodName, MachineName: t.MachineName,
		MemoryLimit: t.MemoryLimitBytes, MainContainerStartedAt: t.MainContainerStartedAt.UTC(), CodeStartedAt: t.CodeStartedAt.UTC(), RuntimeExitedAt: t.RuntimeExitedAt.UTC(),
		Runtime: string(r.Runtime),
		CPUTime: microseconds(n.CPUTime), MemoryPeak: n.MemoryPeakBytes,
		RuntimeStart: microseconds(n.RuntimeStart), WarehouseTime: microseconds(n.WarehouseTime), RuntimeWork: microseconds(n.RuntimeWork)}
	if r.ClockOffset.Known {
		out.ClockOffset = microseconds(&r.ClockOffset.Offset)
	}
	for _, totals := range n.QueryTotals {
		out.Totals = append(out.Totals, totalsJSON{totals})
	}
	for _, q := range n.Queries {
		out.Queries = append(out.Queries, queryJSON{q})
	}
	return out
}

// addTo sets the node telemetry of r to t's.
func (t telemetryJSON) addTo(r *attempt.Record) {
	r.Telemetry = attempt.Telemetry{JobCreatedAt: t.JobCreatedAt, PodHasMachineAt: t.PodHasMachineAt, PodName: t.PodName, MachineName: t.MachineName,
		MemoryLimitBytes: t.MemoryLimit, MainContainerStartedAt: t.MainContainerStartedAt, CodeStartedAt: t.CodeStartedAt, RuntimeExitedAt: t.RuntimeExitedAt}
	r.Runtime = pkgmodel.NodeRuntime(t.Runtime)
	if offset := fromMicroseconds(t.ClockOffset); offset != nil {
		r.ClockOffset = clock.Reading{Offset: *offset, Known: true}
	}
	r.NodeTelemetry = pkgmodel.NodeTelemetry{CPUTime: fromMicroseconds(t.CPUTime), MemoryPeakBytes: t.MemoryPeak,
		RuntimeStart: fromMicroseconds(t.RuntimeStart), WarehouseTime: fromMicroseconds(t.WarehouseTime), RuntimeWork: fromMicroseconds(t.RuntimeWork)}
	for _, totals := range t.Totals {
		r.NodeTelemetry.QueryTotals = append(r.NodeTelemetry.QueryTotals, totals.QueryTotals)
	}
	for _, q := range t.Queries {
		r.NodeTelemetry.Queries = append(r.NodeTelemetry.Queries, q.ListedQuery)
	}
}

// UnmarshalJSON reads the part whole or, when anything in it cannot be read,
// leaves t as it is. It never fails, which would cost the attempt its record.
func (t *telemetryJSON) UnmarshalJSON(raw []byte) error {
	type part telemetryJSON
	var read part
	if err := json.Unmarshal(raw, &read); err == nil {
		*t = telemetryJSON(read)
	}
	return nil
}

// totalsJSON is the totals of one kind of query, written as the list [kind,
// count, time, rows].
type totalsJSON struct{ pkgmodel.QueryTotals }

// MarshalJSON implements json.Marshaler.
func (t totalsJSON) MarshalJSON() ([]byte, error) {
	return encode([]any{t.Kind, t.Count, t.Time.Microseconds(), t.Rows})
}

// UnmarshalJSON implements json.Unmarshaler.
func (t *totalsJSON) UnmarshalJSON(raw []byte) error {
	var took int64
	err := readList(raw, &t.Kind, &t.Count, &took, &t.Rows)
	t.Time = time.Duration(took) * time.Microsecond
	return err
}

// queryJSON is a query of the query list, written as the list [position, kind,
// table, sent, time, rows, marks]: names beside the values of each of 300 queries
// would take more of the list's budget (attempt.MaxQueryListBytes) than the
// values. attempt.QueryCost counts what it takes.
type queryJSON struct{ pkgmodel.ListedQuery }

// The marks of a query, added up.
const (
	markBeforeCodeStart = 1
	markFailed          = 2
)

// MarshalJSON implements json.Marshaler.
func (q queryJSON) MarshalJSON() ([]byte, error) {
	marks := 0
	if q.BeforeCodeStart {
		marks += markBeforeCodeStart
	}
	if q.Failed {
		marks += markFailed
	}
	return encode([]any{q.Position, q.Kind, q.Table, q.SentAfter.Microseconds(), q.Time.Microseconds(), q.Rows, marks})
}

// UnmarshalJSON implements json.Unmarshaler.
func (q *queryJSON) UnmarshalJSON(raw []byte) error {
	var sent, took, marks int64
	err := readList(raw, &q.Position, &q.Kind, &q.Table, &sent, &took, &q.Rows, &marks)
	q.SentAfter, q.Time = time.Duration(sent)*time.Microsecond, time.Duration(took)*time.Microsecond
	q.BeforeCodeStart, q.Failed = marks&markBeforeCodeStart != 0, marks&markFailed != 0
	return err
}

// readList reads the JSON list raw, which has one value for each of into.
func readList(raw []byte, into ...any) error {
	var values []json.RawMessage
	if err := json.Unmarshal(raw, &values); err != nil {
		return err
	}
	if len(values) != len(into) {
		return fmt.Errorf("a list of %d values, not of %d", len(values), len(into))
	}
	for i, value := range values {
		if err := json.Unmarshal(value, into[i]); err != nil {
			return err
		}
	}
	return nil
}

// microseconds is d in whole microseconds, nil when it is.
func microseconds(d *time.Duration) *int64 {
	if d == nil {
		return nil
	}
	return new(d.Microseconds())
}

func fromMicroseconds(us *int64) *time.Duration {
	if us == nil {
		return nil
	}
	return new(time.Duration(*us) * time.Microsecond)
}
