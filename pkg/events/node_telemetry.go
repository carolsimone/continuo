package events

import (
	"math"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// NodeTelemetry is the JSON form of what the node telemetry of an attempt adds up
// to, as the report of the attempt's end carries it and as execution-controller holds
// it in Redis while the attempt runs. model.NodeTelemetry says what each number is. A
// number that is missing is left out.
type NodeTelemetry struct {
	CPUTimeSeconds       *float64      `json:"cpu_time_seconds,omitempty"`
	MemoryPeakBytes      *int64        `json:"memory_peak_bytes,omitempty"`
	RuntimeStartSeconds  *float64      `json:"runtime_start_seconds,omitempty"`
	WarehouseTimeSeconds *float64      `json:"warehouse_time_seconds,omitempty"`
	RuntimeWorkSeconds   *float64      `json:"runtime_work_seconds,omitempty"`
	QueryTotals          []QueryTotals `json:"query_totals,omitempty"`
	Queries              []ListedQuery `json:"queries,omitempty"`
}

// QueryTotals are all the queries of one kind, added up.
type QueryTotals struct {
	Kind        string  `json:"kind"`
	Count       int64   `json:"count"`
	TimeSeconds float64 `json:"time_seconds"`
	Rows        *int64  `json:"rows,omitempty"`
}

// ListedQuery is one query of an attempt's query list.
type ListedQuery struct {
	Position         int64   `json:"position"`
	Kind             string  `json:"kind"`
	Table            string  `json:"table,omitempty"`
	SentAfterSeconds float64 `json:"sent_after_seconds"`
	TimeSeconds      float64 `json:"time_seconds"`
	Rows             *int64  `json:"rows,omitempty"`
	BeforeCodeStart  bool    `json:"before_code_start,omitempty"`
	Failed           bool    `json:"failed,omitempty"`
}

// NodeTelemetryOf renders t for the wire; nil in, nil out.
func NodeTelemetryOf(t *model.NodeTelemetry) *NodeTelemetry {
	if t == nil {
		return nil
	}
	out := &NodeTelemetry{CPUTimeSeconds: secondsIfAny(t.CPUTime), MemoryPeakBytes: t.MemoryPeakBytes, RuntimeStartSeconds: secondsIfAny(t.RuntimeStart),
		WarehouseTimeSeconds: secondsIfAny(t.WarehouseTime), RuntimeWorkSeconds: secondsIfAny(t.RuntimeWork)}
	for _, q := range t.QueryTotals {
		out.QueryTotals = append(out.QueryTotals, QueryTotals{Kind: q.Kind, Count: q.Count, TimeSeconds: secondsOf(q.Time), Rows: q.Rows})
	}
	for _, q := range t.Queries {
		out.Queries = append(out.Queries, ListedQuery{Position: q.Position, Kind: q.Kind, Table: q.Table, SentAfterSeconds: secondsOf(q.SentAfter),
			TimeSeconds: secondsOf(q.Time), Rows: q.Rows, BeforeCodeStart: q.BeforeCodeStart, Failed: q.Failed})
	}
	return out
}

// ToDomain is the node telemetry the report carries; nil in, nil out.
func (t *NodeTelemetry) ToDomain() *model.NodeTelemetry {
	if t == nil {
		return nil
	}
	out := &model.NodeTelemetry{CPUTime: lengthIfAny(t.CPUTimeSeconds), MemoryPeakBytes: t.MemoryPeakBytes, RuntimeStart: lengthIfAny(t.RuntimeStartSeconds),
		WarehouseTime: lengthIfAny(t.WarehouseTimeSeconds), RuntimeWork: lengthIfAny(t.RuntimeWorkSeconds)}
	for _, q := range t.QueryTotals {
		out.QueryTotals = append(out.QueryTotals, model.QueryTotals{Kind: q.Kind, Count: q.Count, Time: lengthOf(q.TimeSeconds), Rows: q.Rows})
	}
	for _, q := range t.Queries {
		out.Queries = append(out.Queries, model.ListedQuery{Position: q.Position, Kind: q.Kind, Table: q.Table, SentAfter: lengthOf(q.SentAfterSeconds),
			Time: lengthOf(q.TimeSeconds), Rows: q.Rows, BeforeCodeStart: q.BeforeCodeStart, Failed: q.Failed})
	}
	return out
}

// secondsOf is d in seconds, to the microsecond, and lengthOf reads it back.
func secondsOf(d time.Duration) float64 { return float64(d.Microseconds()) / 1e6 }

func lengthOf(seconds float64) time.Duration {
	nanoseconds := math.Round(seconds*1e6) * 1e3
	if nanoseconds >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(nanoseconds)
}

// secondsIfAny is secondsOf of a time that can be missing, and lengthIfAny
// lengthOf.
func secondsIfAny(d *time.Duration) *float64 {
	if d == nil {
		return nil
	}
	return new(secondsOf(*d))
}

func lengthIfAny(seconds *float64) *time.Duration {
	if seconds == nil {
		return nil
	}
	return new(lengthOf(*seconds))
}
