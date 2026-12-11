package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
)

// workerRefusalsExecutor is the subset of *sqlx.DB and *sqlx.Tx the
// repository uses.
type workerRefusalsExecutor interface {
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}

type workerRefusalRepository struct {
	exec workerRefusalsExecutor
}

// NewWorkerRefusalRepository returns the repository.WorkerRefusalRepository
// over worker_refusals, on exec: the unit of work's transaction, or the
// database for a statement of its own.
func NewWorkerRefusalRepository(exec workerRefusalsExecutor) repository.WorkerRefusalRepository {
	return &workerRefusalRepository{exec: exec}
}

var _ repository.WorkerRefusalRepository = (*workerRefusalRepository)(nil)

func (r *workerRefusalRepository) Count(ctx context.Context, id workerconn.Identity, rule pkgmodel.WorkerRefusal) error {
	if _, err := r.exec.ExecContext(ctx, `
		INSERT INTO worker_refusals AS f (tenant_id, worker_id, rule, total)
		VALUES ($1, $2, $3, 1)
		ON CONFLICT (tenant_id, worker_id, rule) DO UPDATE SET total = f.total + 1`,
		id.TenantID, id.WorkerID, string(rule)); err != nil {
		return fmt.Errorf("count a refusal of worker %s/%s for %s: %w", id.TenantID, id.WorkerID, rule, err)
	}
	return nil
}
