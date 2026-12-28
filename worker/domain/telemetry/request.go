package telemetry

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// Kind is which of the two requests of a send a request is.
type Kind string

const (
	// KindMetrics is the request with what the main container uses.
	KindMetrics Kind = "metrics"
	// KindTraces is the request with the node's runtime and its queries.
	KindTraces Kind = "traces"
)

// Kinds are both of them.
func Kinds() []Kind { return []Kind{KindMetrics, KindTraces} }

// Request is what one request tells of its attempt. pkg/nodetelemetry/spans.yaml
// says what each number means and when it is missing. Every time in it is on the
// clock of the pod's machine.
type Request struct {
	Kind Kind
	// Usage is what a KindMetrics request tells.
	Usage Usage
	// Runtime and Queries are what a KindTraces request tells. Runtime is nil
	// when the request has no runtime span.
	Runtime *Runtime
	Queries []Query
}

// Usage is what the pod's main container uses, mask's own processes included. A
// number is nil when it was not measured.
type Usage struct {
	WorkingSet *Reading[int64]
	MemoryPeak *Reading[int64]
	CPUTime    *Reading[time.Duration]
}

// Reading is a number and when it was read.
type Reading[T any] struct {
	Value T
	At    time.Time
}

// Runtime is the node's runtime so far, or as a whole in the last send. What is
// missing is nil, or the zero value.
type Runtime struct {
	Started, Ended time.Time
	// LastSend is true in the attempt's last send, where Ended is when the
	// runtime exited.
	LastSend bool
	// WholeQueryList is true when the queries of the send are those of the whole
	// attempt so far, the slowest when there are many. Otherwise they are those that
	// ended since the last send the worker took.
	WholeQueryList bool
	// ClockOffset is the worker's clock less the clock of the pod's machine.
	ClockOffset *time.Duration
	// Program is the runtime that runs the node.
	Program model.NodeRuntime
	// CodeStarted is when the node's code started.
	CodeStarted *time.Time
	// WarehouseTime, StartTime and WorkTime are the stages warehouse time,
	// runtime start and runtime work.
	WarehouseTime, StartTime, WorkTime *time.Duration
	// Totals count the queries that ended so far, one entry for each kind.
	Totals []model.QueryTotals
	// Waiting is the query that has waited longest for its answer: its kind, its
	// position and when it was sent.
	Waiting *Query
}

// Query is one query the node's runtime sent to the warehouse.
type Query struct {
	// ID is the same in every send that has the query.
	ID          string
	Sent, Ended time.Time
	// Kind is the query's first SQL keyword, OTHER for one the span list does
	// not have, so it never holds a piece of the query.
	Kind string
	// Table is empty when the runtime does not name it, and Rows nil when the
	// warehouse reported none.
	Table  string
	Rows   *int64
	Failed bool
	// Position is the query's place among the attempt's queries, from 1.
	Position        int64
	BeforeCodeStart bool
}
