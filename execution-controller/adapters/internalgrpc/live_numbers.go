package internalgrpc

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	executionv1 "github.com/carolsimone/continuo/execution-controller/api/execution/v1"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/identity"
)

// ListLiveNumbers sends the live numbers execution-controller holds of the attempts the
// request names, one message for each attempt of the caller's tenant that has some
// (liveoutput.Service.LiveNumbers). It streams them because the query lists of many
// attempts can be more than one message may hold. A task id that is no id is
// INVALID_ARGUMENT, and a failed read UNAVAILABLE.
func (s *Server) ListLiveNumbers(req *executionv1.ListLiveNumbersRequest, stream executionv1.WorkerQuery_ListLiveNumbersServer) error {
	if s.output == nil {
		return status.Error(codes.Unimplemented, "this port serves no live numbers")
	}
	named := make([]model.TaskAttempt, len(req.GetAttempts()))
	for i, a := range req.GetAttempts() {
		taskID, err := uuid.Parse(a.GetTaskId())
		if err != nil {
			return status.Errorf(codes.InvalidArgument, "the task id %q is no id", a.GetTaskId())
		}
		named[i] = model.TaskAttempt{TaskID: taskID, Attempt: int(a.GetAttempt())}
	}
	ctx := stream.Context()
	held, err := s.output.LiveNumbers(ctx, identity.TenantFromContext(ctx), named)
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		s.logger.Warn("Reading the live numbers of attempts failed", "attempts", len(named), "error", err)
		return status.Error(codes.Unavailable, "the live numbers cannot be read now")
	}
	for name, numbers := range held {
		if err := stream.Send(&executionv1.AttemptLiveNumbers{
			Attempt: &executionv1.AttemptRef{TaskId: name.TaskID.String(), Attempt: int32(name.Attempt)}, //nolint:gosec // it came from an int32 of the request
			Numbers: numbersToProto(numbers), Queries: queriesToProto(numbers.SoFar.Queries)}); err != nil {
			return err
		}
	}
	return nil
}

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
