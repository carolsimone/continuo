// Package runreads serves the run views people read: a run and its tasks and
// attempts, a run's graph, a schedule's completed runs, a release's runs, how far active runs
// are behind the live release, the node history and node list, the schedules of
// the live release with their graphs, how long a schedule takes when it runs to its end
// and where that time goes, and what a rebase of a failed run would run on the live
// release. Each read names the tenant it reads and sees only that tenant's rows.
package runreads

import (
	"context"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/run-controller/domain/projection"
	"github.com/carolsimone/continuo/run-controller/domain/repository"
)

// DefaultPageSize is the run-list page size when the caller sets none;
// MaxPageSize is the largest page served.
const (
	DefaultPageSize = 50
	MaxPageSize     = 200
)

// Service reads the runs of the tenant each read is given; another tenant's
// rows are never read.
type Service struct {
	repo repository.RunReadRepository
}

// New returns a Service over repo.
func New(repo repository.RunReadRepository) *Service {
	return &Service{repo: repo}
}

// GetRunGraph returns the graph of tenantID's run runID.
func (s *Service) GetRunGraph(ctx context.Context, tenantID string, runID uuid.UUID) (projection.RunGraph, error) {
	return s.repo.GetRunGraph(ctx, tenantID, runID)
}

// ListRuns returns one page of the completed runs of tenantID's schedule. A
// page size below 1 becomes DefaultPageSize, one above MaxPageSize becomes
// MaxPageSize, and a negative offset becomes 0.
func (s *Service) ListRuns(ctx context.Context, tenantID, scheduleName string, pageSize, pageOffset int) ([]projection.RunSummary, int, error) {
	pageSize, pageOffset = clampPage(pageSize, pageOffset)
	return s.repo.ListCompletedRuns(ctx, tenantID, scheduleName, pageSize, pageOffset)
}

// ListReleaseRuns returns one page of the runs of tenantID's release
// releaseID, of any status, newest first, only those of kind when it is not
// empty. Paging is clamped as ListRuns does.
func (s *Service) ListReleaseRuns(ctx context.Context, tenantID, releaseID, kind string, pageSize, pageOffset int) ([]projection.RunSummary, int, error) {
	pageSize, pageOffset = clampPage(pageSize, pageOffset)
	return s.repo.ListReleaseRuns(ctx, tenantID, releaseID, kind, pageSize, pageOffset)
}

func clampPage(pageSize, pageOffset int) (int, int) {
	if pageSize < 1 {
		pageSize = DefaultPageSize
	}
	return min(pageSize, MaxPageSize), max(pageOffset, 0)
}

// ListActiveRunDrifts returns tenantID's live promotion seq and the newest
// active run of each of the tenant's schedules.
func (s *Service) ListActiveRunDrifts(ctx context.Context, tenantID string) (int64, []projection.ActiveRunDrift, error) {
	return s.repo.ListActiveRunDrifts(ctx, tenantID)
}
