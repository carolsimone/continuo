package runreads

import (
	"context"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// QueryLists reads the query lists of attempts.
type QueryLists struct {
	lists repository.QueryListReader
}

// NewQueryLists returns a QueryLists over lists.
func NewQueryLists(lists repository.QueryListReader) *QueryLists { return &QueryLists{lists: lists} }

// QueryList is the queries one attempt sent its warehouse: what became of the
// list, the list when it is there, and the totals per kind, which count the queries
// that are not on the list too. TotalCount is how many the totals count.
type QueryList struct {
	State      model.QueryListState
	Queries    []model.ListedQuery
	TotalCount int64
	Totals     []model.QueryTotals
}

// GetAttemptQueries returns the query list of attempt number attempt of
// tenantID's task taskID, or repository.ErrAttemptNotFound.
func (q *QueryLists) GetAttemptQueries(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int32) (QueryList, error) {
	stored, err := q.lists.GetAttemptQueries(ctx, tenantID, taskID, attempt)
	if err != nil {
		return QueryList{}, err
	}
	list := QueryList{Queries: stored.Queries}
	if stored.Telemetry != nil {
		list.Totals = stored.Telemetry.Measured.QueryTotals
	}
	for _, kind := range list.Totals {
		list.TotalCount += kind.Count
	}
	list.State = stateOf(stored, list.TotalCount)
	return list, nil
}

// stateOf is what became of the query list of a, whose totals count totalCount
// queries. An empty list is listed only when the breakdown of a was told: without it
// nobody said anything about the queries.
func stateOf(a projection.AttemptQueries, totalCount int64) model.QueryListState {
	switch {
	case !a.Status.IsFinal():
		return model.QueryListStateNotEnded
	case a.ListDeleted:
		return model.QueryListStateDeleted
	case len(a.Queries) > 0:
		return model.QueryListStateListed
	case totalCount > 0:
		return model.QueryListStateLost
	case a.Telemetry == nil || !a.Telemetry.Measured.HasBreakdown():
		return model.QueryListStateNoBreakdown
	default:
		return model.QueryListStateListed
	}
}
