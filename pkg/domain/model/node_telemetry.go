package model

import "time"

// NodeTelemetry is what the node telemetry of an attempt that ended adds up to:
// what its main container used, how the time of its runtime splits up, and its
// queries. A number that is missing is nil. With no RuntimeStart, WarehouseTime
// and RuntimeWork there is no breakdown of the attempt, and then there are no
// totals and no queries either. The times are whole microseconds.
type NodeTelemetry struct {
	// CPUTime and MemoryPeakBytes are the CPU time and the most memory the main
	// container used, mask's own processes included.
	CPUTime         *time.Duration
	MemoryPeakBytes *int64
	// RuntimeStart, WarehouseTime and RuntimeWork are the split. RuntimeWork is
	// missing alone when the node's code never started.
	RuntimeStart, WarehouseTime, RuntimeWork *time.Duration
	// QueryTotals count the attempt's queries that ended, as its pod told them, one
	// entry for each kind.
	QueryTotals []QueryTotals
	// Queries is the attempt's query list: the queries QueryTotals count, in the
	// order they were sent, or the slowest of them when they are more than the exit
	// record carries. It is empty beside QueryTotals when a restart of the worker may
	// have lost some of them, and in a report that tells the attempt's end again.
	Queries []ListedQuery
}

// HasBreakdown reports whether t tells how the time of the runtime splits up.
func (t NodeTelemetry) HasBreakdown() bool { return t.RuntimeStart != nil && t.WarehouseTime != nil }

// QueryTotals are all the queries of one kind, added up.
type QueryTotals struct {
	// Kind is the queries' first SQL keyword, a value of db.operation.name in
	// pkg/nodetelemetry/spans.yaml.
	Kind  string
	Count int64
	Time  time.Duration
	// Rows is nil when the warehouse reported none for any of them.
	Rows *int64
}

// ListedQuery is one query of an attempt's query list. It never holds the
// query's text.
type ListedQuery struct {
	// Position is the query's place among all of the attempt's, from 1.
	Position int64
	// Kind is as in QueryTotals, and Table empty when the runtime does not name
	// it.
	Kind, Table string
	// SentAfter is how long after the main container's start the runtime sent the
	// query, and Time how long it then waited for the answer.
	SentAfter, Time time.Duration
	// Rows is nil when the warehouse reported none.
	Rows *int64
	// BeforeCodeStart is true for a query the runtime sent before the node's code
	// started.
	BeforeCodeStart bool
	Failed          bool
}
