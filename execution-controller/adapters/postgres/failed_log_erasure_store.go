package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/google/uuid"
	"github.com/lib/pq"
)

// FailedLogErasureStore implements ports.FailedLogErasureStore over the deployments and
// worker_connections tables. Each call is one statement, so it runs in
// autocommit and holds no transaction across the object deletes between
// them.
type FailedLogErasureStore struct {
	exec         outbox.Executor
	deployments  *deploymentsRepository
	endedAsParam any
	legsAsParam  any
}

var _ ports.FailedLogErasureStore = (*FailedLogErasureStore)(nil)

// NewFailedLogErasureStore builds the store over exec, a *sqlx.DB.
func NewFailedLogErasureStore(exec outbox.Executor, logger *slog.Logger) *FailedLogErasureStore {
	var ended []model.Status
	for _, s := range model.AllStatuses() {
		if s.Ended() {
			ended = append(ended, s)
		}
	}
	return &FailedLogErasureStore{
		exec:         exec,
		deployments:  &deploymentsRepository{exec: exec, logger: logger},
		endedAsParam: pq.Array(model.StatusStrings(ended)),
		legsAsParam:  pq.Array(model.ModeStrings(model.LegModes())),
	}
}

// ConnectedWorkers reads the workers of tenantID whose lease an instance
// holds and that is valid by the database's clock.
func (s *FailedLogErasureStore) ConnectedWorkers(ctx context.Context, tenantID string) ([]string, error) {
	var workers []string
	if err := s.exec.SelectContext(ctx, &workers, `SELECT worker_id FROM worker_connections
		WHERE tenant_id = $1 AND held_by_instance IS NOT NULL AND valid_until > now()
		ORDER BY worker_id`, tenantID); err != nil {
		return nil, fmt.Errorf("read the connected workers of tenant %s: %w", tenantID, err)
	}
	return workers, nil
}

// OpenOfTenant reads up to limit deployments of tenantID whose status is not
// one a deployment has ended in.
func (s *FailedLogErasureStore) OpenOfTenant(ctx context.Context, tenantID string, limit int) ([]*model.Deployment, error) {
	return s.selectDeployments(ctx, fmt.Sprintf("the deployments of tenant %s that have not ended", tenantID), `
		WHERE tenant_id = $1 AND NOT (status = ANY($2))
		ORDER BY id
		LIMIT $3`, tenantID, s.endedAsParam, limit)
}

// PageOfTenant reads up to limit deployments of tenantID after the id after.
func (s *FailedLogErasureStore) PageOfTenant(ctx context.Context, tenantID string, after uuid.UUID, limit int) ([]*model.Deployment, error) {
	return s.selectDeployments(ctx, fmt.Sprintf("the deployments of tenant %s after %s", tenantID, after), `
		WHERE tenant_id = $1 AND id > $2
		ORDER BY id
		LIMIT $3`, tenantID, after, limit)
}

// AttemptOfTenant reads the production deployment of the task's attempt
// stored under tenantID.
func (s *FailedLogErasureStore) AttemptOfTenant(ctx context.Context, tenantID string, taskID uuid.UUID, attempt int) (*model.Deployment, bool, error) {
	ds, err := s.selectDeployments(ctx, fmt.Sprintf("attempt %d of task %s", attempt, taskID), `
		WHERE tenant_id = $1 AND task_id = $2 AND mode = $3 AND attempt = $4`,
		tenantID, taskID, string(model.ModeProduction), attempt)
	if err != nil || len(ds) == 0 {
		return nil, false, err
	}
	return ds[0], true, nil
}

// LegsOfReleaseNode reads the release check leg deployments of tenantID for
// the release and node.
func (s *FailedLogErasureStore) LegsOfReleaseNode(ctx context.Context, tenantID, releaseID, nodeID string) ([]*model.Deployment, error) {
	return s.selectDeployments(ctx, fmt.Sprintf("the leg deployments of node %s of release %s", nodeID, releaseID), `
		WHERE tenant_id = $1 AND release_id = $2 AND node_id = $3 AND mode = ANY($4)
		ORDER BY id`, tenantID, releaseID, nodeID, s.legsAsParam)
}

// SaveErased writes the columns failed-log erasure changes (error_message,
// dbt_log_uri, run_results_uri, facts and last_report) from d, in a row that
// has ended; a row that has not ended, or is gone, is left as it is.
func (s *FailedLogErasureStore) SaveErased(ctx context.Context, d *model.Deployment) error {
	facts, err := encodeFacts(d.Facts())
	if err != nil {
		return fmt.Errorf("save the failed-log erasure of deployment %s: %w", d.ID(), err)
	}
	report, err := encodeReport(d)
	if err != nil {
		return fmt.Errorf("save the failed-log erasure of deployment %s: %w", d.ID(), err)
	}
	if _, err := s.exec.ExecContext(ctx, `UPDATE deployments
		SET error_message = $2, dbt_log_uri = $3, run_results_uri = $4, facts = $5, last_report = $6
		WHERE id = $1 AND status = ANY($7)`,
		d.ID(), d.ErrorMessage(), nullableStr(d.DBTLogURI()), nullableStr(d.DBTRunResultsURI()), facts, report,
		s.endedAsParam); err != nil {
		return fmt.Errorf("save the failed-log erasure of deployment %s: %w", d.ID(), err)
	}
	return nil
}

// selectDeployments reads the deployments the filter (a WHERE clause and
// what follows it) selects; what names them in an error.
func (s *FailedLogErasureStore) selectDeployments(ctx context.Context, what, filter string, args ...any) ([]*model.Deployment, error) {
	var rows []*deploymentRow
	if err := s.exec.SelectContext(ctx, &rows, `SELECT`+validationSelectColumns+`
		FROM deployments`+filter, args...); err != nil {
		return nil, fmt.Errorf("read %s: %w", what, err)
	}
	out := make([]*model.Deployment, len(rows))
	for i, row := range rows {
		out[i] = s.deployments.toAggregate(row)
	}
	return out, nil
}
