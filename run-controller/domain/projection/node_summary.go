// Package projection holds read-only join shapes returned by query-side
// repositories. These are not aggregates and carry no invariants.
package projection

import "time"

// NodeSummary is one row of the node list: a node of the live release, its
// type, whether it is dormant, plus aggregate stats computed over that node's
// most recent runs (the stats window, capped at 50). Returned by the ListNodes
// gRPC method.
//
// A node that never ran has RunCount 0, no LastStatus and a nil LastRunAt.
// A -1 on SuccessRatePct / MedianDurationSec / P95DurationSec means "undefined":
// no terminal runs in the window, or no succeeded attempt with a measurable
// duration (durations come from each task's succeeded attempt only). The
// repository converts these to nulls at the BFF boundary so the UI renders "—".
type NodeSummary struct {
	ProjectName string
	SchemaName  string
	TableName   string
	// NodeType is the node's type in the live release, such as dbt-model.
	NodeType string
	// Dormant is true for a node continuo builds that belongs to no schedule
	// (model.IsDormant).
	Dormant           bool
	RunCount          int
	SuccessRatePct    int
	MedianDurationSec int
	P95DurationSec    int
	// FlakyRatePct is the share of the window's tasks that needed more than
	// their first attempt (attempt > 0).
	FlakyRatePct int
	LastStatus   string
	// LastRunAt is when the run of the node's newest task of the row's
	// operation dimension was created (for the run dimension, a run or
	// full_refresh task); nil when the node has no task of that dimension.
	LastRunAt *time.Time
	// Operation is the run/test/build dimension this node-list row was scoped
	// to when queried: "run" | "test" | "build".
	Operation string
	// TimeoutSeconds is the task timeout the live release declares for the
	// node; nil when the node declares none.
	TimeoutSeconds *int
}
