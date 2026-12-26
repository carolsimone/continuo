package runservice

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
	runv1 "github.com/carolsimone/continuo/run-controller/proto/run/v1"
)

// ListAttemptQueries returns the query list of one attempt of the request's
// tenant; another tenant's attempt is not found.
func (s *Server) ListAttemptQueries(ctx context.Context, req *runv1.ListAttemptQueriesRequest) (*runv1.ListAttemptQueriesResponse, error) {
	tenantID, err := requestTenant(ctx)
	if err != nil {
		return nil, err
	}
	taskID, err := parseUUID("task_id", req.GetTaskId())
	if err != nil {
		return nil, err
	}
	if req.GetAttempt() < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "attempt must be 0 or more, got %d", req.GetAttempt())
	}

	list, err := s.reads.Queries.GetAttemptQueries(ctx, tenantID, taskID, req.GetAttempt())
	switch {
	case errors.Is(err, repository.ErrAttemptNotFound):
		return nil, status.Errorf(codes.NotFound, "attempt %d of task %s not found", req.GetAttempt(), taskID)
	case err != nil:
		return nil, s.internalError("ListAttemptQueries", err, "task_id", taskID, "attempt", req.GetAttempt())
	}
	resp := &runv1.ListAttemptQueriesResponse{
		State: string(list.State), TotalCount: list.TotalCount, Totals: toProtoQueryTotals(list.Totals),
		Queries: make([]*runv1.ListedQuery, 0, len(list.Queries)),
	}
	for _, q := range list.Queries {
		resp.Queries = append(resp.Queries, &runv1.ListedQuery{
			Position: q.Position, Kind: q.Kind, Table: q.Table,
			SentAfterMilliseconds: inMilliseconds(q.SentAfter), Milliseconds: inMilliseconds(q.Time),
			Rows: q.Rows, BeforeCodeStart: q.BeforeCodeStart, Failed: q.Failed,
		})
	}
	return resp, nil
}

// toProtoQueryTotals renders the totals of an attempt's queries, one entry per
// kind.
func toProtoQueryTotals(totals []model.QueryTotals) []*runv1.QueryTotals {
	out := make([]*runv1.QueryTotals, 0, len(totals))
	for _, t := range totals {
		out = append(out, &runv1.QueryTotals{Kind: t.Kind, Count: t.Count, Milliseconds: inMilliseconds(t.Time), Rows: t.Rows})
	}
	return out
}

// inMilliseconds is d in milliseconds, with its fraction: a query can take less
// than one.
func inMilliseconds(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
