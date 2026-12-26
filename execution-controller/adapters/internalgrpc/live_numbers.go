package internalgrpc

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// numbersToProto is the wire form of an attempt's live numbers, without its query
// list. A number that is missing stays unset.
func numbersToProto(n model.KeptNumbers) *executionv1.LiveNumbers {
	out := &executionv1.LiveNumbers{At: timestamppb.New(n.At), Stage: string(n.Stage), MemoryBytes: n.MemoryBytes, MemoryPeakBytes: n.SoFar.MemoryPeakBytes,
		CpuTimeMilliseconds: wholeMilliseconds(n.SoFar.CPUTime), RuntimeStartMilliseconds: wholeMilliseconds(n.SoFar.RuntimeStart),
		WarehouseTimeMilliseconds: wholeMilliseconds(n.SoFar.WarehouseTime), RuntimeWorkMilliseconds: wholeMilliseconds(n.SoFar.RuntimeWork)}
	if q := n.Waiting; q != nil {
		out.Waiting = &executionv1.WaitingQuery{Position: q.Position, Kind: q.Kind, Milliseconds: inMilliseconds(q.Time)}
	}
	for _, q := range n.SoFar.QueryTotals {
		out.QueryTotals = append(out.QueryTotals, &executionv1.QueryTotals{Kind: q.Kind, Count: q.Count, Milliseconds: inMilliseconds(q.Time), Rows: q.Rows})
	}
	return out
}

// queriesToProto is the wire form of an attempt's query list.
func queriesToProto(queries []pkgmodel.ListedQuery) *executionv1.QueryList {
	out := &executionv1.QueryList{}
	for _, q := range queries {
		out.Queries = append(out.Queries, &executionv1.ListedQuery{Position: q.Position, Kind: q.Kind, Table: q.Table,
			SentAfterMilliseconds: inMilliseconds(q.SentAfter), Milliseconds: inMilliseconds(q.Time), Rows: q.Rows,
			BeforeCodeStart: q.BeforeCodeStart, Failed: q.Failed})
	}
	return out
}

// inMilliseconds is d in milliseconds, to the microsecond.
func inMilliseconds(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// wholeMilliseconds is d in whole milliseconds, nil when d is.
func wholeMilliseconds(d *time.Duration) *int64 {
	if d == nil {
		return nil
	}
	return new(d.Milliseconds())
}
