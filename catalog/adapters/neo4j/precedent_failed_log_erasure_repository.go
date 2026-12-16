package neo4jinfra

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/domain/repository"
	"github.com/carolsimone/continuo/catalog/service/uow"
)

// eraseFailureTextCypher is the part of both failed-log erasure statements that follows
// the MATCH of the failure precedents in scope (rej). It keeps those not yet
// erased or still holding a failure line or a log address, notes which hold
// one (held), and, unless $dry_run, removes both properties and stamps
// erased_at, keeping the first failed-log erasure's time. It returns one row: how many
// it marked erased and how many held text.
const eraseFailureTextCypher = `
WITH DISTINCT rej
WHERE rej.erased_at IS NULL OR rej.error_excerpt IS NOT NULL OR rej.dbt_log_uri IS NOT NULL
WITH rej, (coalesce(rej.error_excerpt, '') <> '' OR coalesce(rej.dbt_log_uri, '') <> '') AS held
FOREACH (_ IN CASE WHEN $dry_run THEN [] ELSE [1] END |
  SET rej.error_excerpt = null,
      rej.dbt_log_uri = null,
      rej.erased_at = coalesce(rej.erased_at, $erased_at))
RETURN count(rej) AS erased, sum(CASE WHEN held THEN 1 ELSE 0 END) AS failure_lines`

// eraseTenantPrecedentsCypher erases every failure precedent of the tenant.
const eraseTenantPrecedentsCypher = `
MATCH (rej:FailurePrecedent {tenant_id: $tenant_id})` + eraseFailureTextCypher

// eraseNamedPrecedentsCypher erases the tenant's failure precedents $refs
// names; a ref that matches none adds no row.
const eraseNamedPrecedentsCypher = `
UNWIND $refs AS r
MATCH (rej:FailurePrecedent {tenant_id: $tenant_id, release_id: r.release_id, node_id: r.node_id})` + eraseFailureTextCypher

// PrecedentFailedLogErasureRepository erases the failure text of a tenant's failure
// precedents in Neo4j. Each call runs in one write transaction that first
// locks the tenant's backup gate, as every catalog write does; a dry run
// rolls its transaction back.
type PrecedentFailedLogErasureRepository struct {
	client Neo4jClient
	logger *slog.Logger
}

var _ repository.PrecedentFailedLogErasureRepository = (*PrecedentFailedLogErasureRepository)(nil)

// NewPrecedentFailedLogErasureRepository returns a PrecedentFailedLogErasureRepository that
// writes to client's graph.
func NewPrecedentFailedLogErasureRepository(client Neo4jClient, logger *slog.Logger) *PrecedentFailedLogErasureRepository {
	return &PrecedentFailedLogErasureRepository{client: client, logger: logger}
}

// EraseTenant erases every failure precedent of tenantID.
func (r *PrecedentFailedLogErasureRepository) EraseTenant(ctx context.Context, tenantID string, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	return r.erase(ctx, tenantID, eraseTenantPrecedentsCypher, map[string]any{}, erasedAt, dryRun)
}

// ErasePrecedents erases each failure precedent of tenantID that refs names.
func (r *PrecedentFailedLogErasureRepository) ErasePrecedents(ctx context.Context, tenantID string, refs []casebase.PrecedentRef, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	if len(refs) == 0 {
		return casebase.FailedLogErasureCounts{}, nil
	}
	params := make([]map[string]any, 0, len(refs))
	for _, ref := range refs {
		params = append(params, map[string]any{"release_id": ref.ReleaseID, "node_id": ref.NodeID})
	}
	return r.erase(ctx, tenantID, eraseNamedPrecedentsCypher, map[string]any{"refs": params}, erasedAt, dryRun)
}

// erase runs one failed-log erasure statement behind the tenant's backup gate. It
// returns uow.ErrWritesPaused, erasing nothing, while a backup or a restore
// holds the tenant's lease.
func (r *PrecedentFailedLogErasureRepository) erase(ctx context.Context, tenantID, cypher string, params map[string]any, erasedAt time.Time, dryRun bool) (casebase.FailedLogErasureCounts, error) {
	var out casebase.FailedLogErasureCounts
	// The Neo4j Go driver names a time.Time's zone by its Location().String(),
	// and Neo4j rejects time.Local's "Local", so the time is sent in UTC.
	params["erased_at"] = erasedAt.UTC()
	params["dry_run"] = dryRun
	err := inWriteTx(ctx, r.client, tenantID, func(run TenantRunner) (bool, error) {
		gate, err := lockBackupGate(ctx, run)
		if err != nil {
			return false, err
		}
		if gate.held {
			r.logger.Debug("failed-log erasure paused by the backup lease", "tenant_id", tenantID)
			return false, fmt.Errorf("tenant %q: %w", tenantID, uow.ErrWritesPaused)
		}
		res, err := run.Run(ctx, cypher, params)
		if err != nil {
			return false, fmt.Errorf("erase failure precedents: %w", err)
		}
		rec, err := res.Single(ctx)
		if err != nil {
			return false, fmt.Errorf("read failed-log erasure counts: %w", err)
		}
		erased, _ := rec.Get("erased")
		lines, _ := rec.Get("failure_lines")
		e, eOK := erased.(int64)
		l, lOK := lines.(int64)
		if !eOK || !lOK {
			return false, fmt.Errorf("neo4j: failed-log erasure counts are %T and %T, want integers", erased, lines)
		}
		out = casebase.FailedLogErasureCounts{FailureLines: l, Erased: e}
		if dryRun {
			return false, nil
		}
		if err := unlockBackupGate(ctx, run); err != nil {
			return false, err
		}
		return true, nil
	})
	if err != nil {
		return casebase.FailedLogErasureCounts{}, err
	}
	return out, nil
}
