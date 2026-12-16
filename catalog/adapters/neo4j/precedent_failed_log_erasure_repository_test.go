package neo4jinfra_test

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	neo4jinfra "github.com/carolsimone/continuo/catalog/adapters/neo4j"
	"github.com/carolsimone/continuo/catalog/domain/casebase"
	"github.com/carolsimone/continuo/catalog/service/failedlogerasure/failedlogerasuretest"
	"github.com/carolsimone/continuo/catalog/service/ports"
	"github.com/carolsimone/continuo/catalog/service/queries"
	"github.com/carolsimone/continuo/catalog/service/uow"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failedLogErasureStore is the failed-log erasure contract's Store on the docker-compose Neo4j:
// the real PrecedentFailedLogErasureRepository, with failure precedents planted and
// read by Cypher. Every tenant it plants is deleted when its test ends.
type failedLogErasureStore struct {
	*neo4jinfra.PrecedentFailedLogErasureRepository
	client neo4jinfra.Neo4jClient
}

var _ failedlogerasuretest.Store = (*failedLogErasureStore)(nil)

func newFailedLogErasureStore(t *testing.T) *failedLogErasureStore {
	t.Helper()
	client := newTestClient(t)
	return &failedLogErasureStore{
		PrecedentFailedLogErasureRepository: neo4jinfra.NewPrecedentFailedLogErasureRepository(client, failedLogErasureTestLogger()),
		client:                              client,
	}
}

func failedLogErasureTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// cleanupTenant deletes every node of tenantID when the test ends.
func cleanupTenant(t *testing.T, client neo4jinfra.Neo4jClient, tenantID string) {
	t.Helper()
	t.Cleanup(func() {
		runCypher(t, client, `MATCH (n {tenant_id: $tenant_id}) DETACH DELETE n`, map[string]any{"tenant_id": tenantID})
	})
}

func runCypher(t *testing.T, client neo4jinfra.Neo4jClient, cypher string, params map[string]any) []*neo4j.Record {
	t.Helper()
	ctx := context.Background()
	s := client.NewSession(ctx, neo4j.AccessModeWrite)
	defer s.Close(ctx)
	res, err := s.Run(ctx, cypher, params)
	require.NoError(t, err)
	recs, err := res.Collect(ctx)
	require.NoError(t, err)
	return recs
}

// Plant creates the failure precedent with its signature hub, leaving out
// the failure line and the log address when p has none, as a stub holds none.
func (s *failedLogErasureStore) Plant(t *testing.T, tenantID string, p casebase.FailurePrecedent) {
	t.Helper()
	cleanupTenant(t, s.client, tenantID)
	runCypher(t, s.client, `
		CREATE (rej:FailurePrecedent {tenant_id: $tenant_id, release_id: $release_id, node_id: $node_id,
		        stage: $stage, category: $category, reason: $reason, at: $at})
		FOREACH (_ IN CASE WHEN $excerpt = '' THEN [] ELSE [1] END | SET rej.error_excerpt = $excerpt)
		FOREACH (_ IN CASE WHEN $uri = '' THEN [] ELSE [1] END | SET rej.dbt_log_uri = $uri)
		MERGE (sig:ErrorSignature {tenant_id: $tenant_id, signature: $signature})
		MERGE (rej)-[:HAS_SIGNATURE]->(sig)`,
		map[string]any{
			"tenant_id": tenantID, "release_id": p.ReleaseID, "node_id": p.NodeID,
			"stage": p.Stage, "category": p.Category, "reason": p.Reason, "at": p.At.UTC(),
			"excerpt": p.ErrorExcerpt, "uri": p.DBTLogURI, "signature": p.Signature,
		})
}

// Find reads the failure precedent with its signature.
func (s *failedLogErasureStore) Find(t *testing.T, tenantID string, ref casebase.PrecedentRef) (casebase.FailurePrecedent, bool) {
	t.Helper()
	recs := runCypher(t, s.client, `
		MATCH (rej:FailurePrecedent {tenant_id: $tenant_id, release_id: $release_id, node_id: $node_id})
		OPTIONAL MATCH (rej)-[:HAS_SIGNATURE]->(sig:ErrorSignature {tenant_id: $tenant_id})
		RETURN coalesce(rej.error_excerpt, '') AS excerpt, coalesce(rej.dbt_log_uri, '') AS uri,
		       rej.erased_at AS erased_at, coalesce(sig.signature, '') AS signature`,
		map[string]any{"tenant_id": tenantID, "release_id": ref.ReleaseID, "node_id": ref.NodeID})
	if len(recs) == 0 {
		return casebase.FailurePrecedent{}, false
	}
	rec := recs[0]
	p := casebase.FailurePrecedent{ReleaseID: ref.ReleaseID, NodeID: ref.NodeID}
	v, _ := rec.Get("excerpt")
	p.ErrorExcerpt, _ = v.(string)
	v, _ = rec.Get("uri")
	p.DBTLogURI, _ = v.(string)
	v, _ = rec.Get("signature")
	p.Signature, _ = v.(string)
	if v, _ := rec.Get("erased_at"); v != nil {
		p.ErasedAt, _ = v.(time.Time)
	}
	return p, true
}

// HoldBackupLease takes the tenant's backup lease, as a backup does.
func (s *failedLogErasureStore) HoldBackupLease(t *testing.T, tenantID string) {
	t.Helper()
	lease := neo4jinfra.NewBackupLease(s.client, failedLogErasureTestLogger())
	require.NoError(t, lease.Acquire(context.Background(), tenantID, ports.LeaseBackup, "failed-log erasure-test", time.Minute))
	t.Cleanup(func() { _ = lease.Release(context.Background(), tenantID, "failed-log erasure-test") })
}

func TestPrecedentFailedLogErasureRepositoryHoldsTheContract(t *testing.T) {
	failedlogerasuretest.RunPrecedentFailedLogErasureContract(t, func(t *testing.T) failedlogerasuretest.Store {
		return newFailedLogErasureStore(t)
	})
}

// failedLogErasureCaseBase is a tenant's case base written through the unit of work,
// as the case-base consumer groups write it.
type failedLogErasureCaseBase struct {
	tenant string
	uow    uow.UnitOfWork
}

func (c failedLogErasureCaseBase) write(t *testing.T, group string, fn func(ctx context.Context, tx uow.Tx) error) {
	t.Helper()
	m := uow.Marker{TenantID: c.tenant, Group: group, MessageID: uuid.NewString()}
	require.NoError(t, c.uow.Write(context.Background(), m, true, fn))
}

func (c failedLogErasureCaseBase) recordFailurePrecedent(t *testing.T, p casebase.FailurePrecedent) {
	t.Helper()
	c.write(t, streams.CatalogHealTriggeredFailurePrecedents, func(ctx context.Context, tx uow.Tx) error {
		return tx.CaseBase().RecordFailurePrecedent(ctx, c.tenant, p)
	})
}

// resolveByFix opens a fix PR for the failure precedent and merges it, so
// the failure precedent carries [:PROPOSED] and [:RESOLVED_BY] to its :Fix.
func (c failedLogErasureCaseBase) resolveByFix(t *testing.T, ref casebase.PrecedentRef, fixID string, at time.Time) {
	t.Helper()
	c.write(t, streams.CatalogFixPrOpenedFixes, func(ctx context.Context, tx uow.Tx) error {
		return tx.CaseBase().RecordFix(ctx, c.tenant,
			casebase.Fix{FixID: fixID, ReleaseID: ref.ReleaseID, NodeID: ref.NodeID},
			casebase.PullRequest{FixID: fixID, Project: "core", PrURL: "https://example.test/pr/7", PrNumber: 7, State: "open", OpenedBy: "agent", OpenedAt: at})
	})
	c.write(t, streams.CatalogFixPrClosedProvenance, func(ctx context.Context, tx uow.Tx) error {
		return tx.CaseBase().RecordPullRequestOutcome(ctx, c.tenant, casebase.PullRequestOutcome{
			FixID: fixID, ReleaseID: ref.ReleaseID, Project: "core", Outcome: "merged",
			ClosedAt: at.Add(time.Hour), PrURL: "https://example.test/pr/7", PrNumber: 7,
			ResolvedNodeIDs: []string{ref.NodeID},
		})
	})
}

// TestErasedPrecedentKeepsItsSignatureAndFixAndReadsAsErased erases acme's
// case base and reads it back through GetPrecedents: the failure precedent
// keeps its signature edge and its fix edges, reads with no failure line and
// with its failed-log erasure time, and globex's failure precedent of the same release
// and node reads whole.
func TestErasedPrecedentKeepsItsSignatureAndFixAndReadsAsErased(t *testing.T) {
	client := newTestClient(t)
	run := uuid.NewString()
	acme, globex := "failed-log erasure-acme-"+run, "failed-log erasure-globex-"+run
	cleanupTenant(t, client, acme)
	cleanupTenant(t, client, globex)
	writer := neo4jinfra.NewUnitOfWork(client, failedLogErasureTestLogger())
	at := time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC)
	erasedAt := time.Date(2026, time.December, 16, 9, 30, 0, 0, time.UTC)
	ref := casebase.PrecedentRef{ReleaseID: "rel-1", NodeID: "analytics.orders"}
	failure := casebase.FailurePrecedent{
		ReleaseID: ref.ReleaseID, NodeID: ref.NodeID, Stage: "validation", Category: "logic",
		Reason: "logic:not_null", Signature: "sig-not-null", At: at,
		ErrorExcerpt: "null value in column email", DBTLogURI: "s3://continuo/failed-logs/rel-1/analytics.orders.log",
	}
	for _, tenant := range []string{acme, globex} {
		cb := failedLogErasureCaseBase{tenant: tenant, uow: writer}
		cb.recordFailurePrecedent(t, failure)
		cb.resolveByFix(t, ref, "fix-1", at.Add(time.Minute))
	}

	got, err := neo4jinfra.NewPrecedentFailedLogErasureRepository(client, failedLogErasureTestLogger()).EraseTenant(context.Background(), acme, erasedAt, false)
	require.NoError(t, err)
	assert.Equal(t, casebase.FailedLogErasure{FailureLines: 1, Erased: 1}, got)

	recs := runCypher(t, client, `
		MATCH (rej:FailurePrecedent {tenant_id: $tenant_id, release_id: 'rel-1', node_id: 'analytics.orders'})
		RETURN exists { (rej)-[:HAS_SIGNATURE]->(:ErrorSignature {signature: 'sig-not-null'}) } AS signed,
		       exists { (rej)-[:PROPOSED]->(:Fix {fix_id: 'fix-1'}) } AS proposed,
		       exists { (rej)-[:RESOLVED_BY]->(:Fix {fix_id: 'fix-1'}) } AS resolved,
		       rej.error_excerpt IS NULL AND rej.dbt_log_uri IS NULL AS emptied`,
		map[string]any{"tenant_id": acme})
	require.Len(t, recs, 1)
	for _, col := range []string{"signed", "proposed", "resolved", "emptied"} {
		v, _ := recs[0].Get(col)
		assert.Equal(t, true, v, col)
	}

	reader := queries.NewPrecedentQueryService(newPrecedentReader(client))
	erased, err := reader.GetPrecedents(context.Background(), acme, "sig-not-null", "", "", 5, false)
	require.NoError(t, err)
	require.Len(t, erased, 1)
	assert.Empty(t, erased[0].Failure.ErrorExcerpt)
	assert.Empty(t, erased[0].Failure.DBTLogURI)
	assert.True(t, erased[0].Failure.ErasedAt.Equal(erasedAt), "erased at %v, got %v", erasedAt, erased[0].Failure.ErasedAt)
	assert.True(t, erased[0].Resolved, "the fix still resolves it")
	require.Len(t, erased[0].Fixes, 1)
	assert.Equal(t, "fix-1", erased[0].Fixes[0].FixID)

	whole, err := reader.GetPrecedents(context.Background(), globex, "sig-not-null", "", "", 5, false)
	require.NoError(t, err)
	require.Len(t, whole, 1)
	assert.Equal(t, failure.ErrorExcerpt, whole[0].Failure.ErrorExcerpt)
	assert.Equal(t, failure.DBTLogURI, whole[0].Failure.DBTLogURI)
	assert.True(t, whole[0].Failure.ErasedAt.IsZero())
}

// TestRedeliveredTriggerDoesNotRestoreAnErasedFailureLine records a failure
// precedent, erases it, then records the same trigger again, as a redelivery
// or a dead letter's redrive does: the failure line and the log address stay
// absent and the failed-log erasure time stays.
func TestRedeliveredTriggerDoesNotRestoreAnErasedFailureLine(t *testing.T) {
	client := newTestClient(t)
	acme := "failed-log erasure-acme-" + uuid.NewString()
	cleanupTenant(t, client, acme)
	cb := failedLogErasureCaseBase{tenant: acme, uow: neo4jinfra.NewUnitOfWork(client, failedLogErasureTestLogger())}
	ref := casebase.PrecedentRef{ReleaseID: "rel-1", NodeID: "analytics.orders"}
	failure := casebase.FailurePrecedent{
		ReleaseID: ref.ReleaseID, NodeID: ref.NodeID, Stage: "validation", Category: "logic",
		Reason: "logic:not_null", Signature: "sig-not-null", At: time.Date(2026, time.December, 1, 8, 0, 0, 0, time.UTC),
		ErrorExcerpt: "null value in column email", DBTLogURI: "s3://continuo/failed-logs/rel-1/analytics.orders.log",
	}
	cb.recordFailurePrecedent(t, failure)
	erasedAt := time.Date(2026, time.December, 16, 9, 30, 0, 0, time.UTC)
	store := &failedLogErasureStore{PrecedentFailedLogErasureRepository: neo4jinfra.NewPrecedentFailedLogErasureRepository(client, failedLogErasureTestLogger()), client: client}
	_, err := store.ErasePrecedents(context.Background(), acme, []casebase.PrecedentRef{ref}, erasedAt, false)
	require.NoError(t, err)

	cb.recordFailurePrecedent(t, failure)

	p, ok := store.Find(t, acme, ref)
	require.True(t, ok)
	assert.Empty(t, p.ErrorExcerpt)
	assert.Empty(t, p.DBTLogURI)
	assert.True(t, p.ErasedAt.Equal(erasedAt))
	assert.Equal(t, "sig-not-null", p.Signature)
}
