package run

import (
	"fmt"
	"math"
	"strings"
	"time"

	runv1 "github.com/carolsimone/continuo/cli/proto/run/v1"
)

// queryTotalsEntry is all the queries of one kind, added up. Rows is nil when the
// warehouse reported none for any of them.
type queryTotalsEntry struct {
	Kind         string  `json:"kind"`
	Count        int64   `json:"count"`
	Milliseconds float64 `json:"milliseconds"`
	Rows         *int64  `json:"rows,omitempty"`
}

// toQueryTotals converts totals; the list is never nil, so it prints as [] and
// not null.
func toQueryTotals(totals []*runv1.QueryTotals) []queryTotalsEntry {
	out := make([]queryTotalsEntry, 0, len(totals))
	for _, t := range totals {
		out = append(out, queryTotalsEntry{Kind: t.GetKind(), Count: t.GetCount(), Milliseconds: t.GetMilliseconds(), Rows: t.Rows})
	}
	return out
}

// allQueries writes totals for a person: how many queries there are, and for each
// kind how many and how long they took together.
func allQueries(totals []queryTotalsEntry) string {
	var count int64
	kinds := make([]string, 0, len(totals))
	for _, t := range totals {
		count += t.Count
		kinds = append(kinds, fmt.Sprintf("%d %s in %s", t.Count, t.Kind, queryTime(t.Milliseconds)))
	}
	return fmt.Sprintf("%s: %s", queryCount(count), strings.Join(kinds, ", "))
}

// queryCount writes n queries.
func queryCount(n int64) string {
	if n == 1 {
		return "1 query"
	}
	return fmt.Sprintf("%d queries", n)
}

// queryTime renders the milliseconds of a query as a person reads a duration: to
// the millisecond, and one below a millisecond to the microsecond.
func queryTime(milliseconds float64) string {
	d := time.Duration(math.Round(milliseconds*1000)) * time.Microsecond
	if d >= time.Millisecond {
		d = d.Round(time.Millisecond)
	}
	return d.String()
}
