package deployer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- fakes -----------------------------------------------------------------

// fakeDeploymentRepo is an in-memory DeploymentRepository sufficient for the
// validation dispatch/aggregate unit tests.
type fakeDeploymentRepo struct {
	saved      []*model.Deployment
	saveErr    error
	pending    int
	pendingErr error
	results    []*model.Deployment
	resultsErr error
	// calls records the ordered sequence of method names so a test can assert
	// Save persists the terminal outcome before the aggregate gate counts.
	calls []string
}

func (r *fakeDeploymentRepo) Add(context.Context, *model.Deployment) error { return nil }
func (r *fakeDeploymentRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *fakeDeploymentRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *fakeDeploymentRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *fakeDeploymentRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *fakeDeploymentRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *fakeDeploymentRepo) Save(_ context.Context, d *model.Deployment) error {
	if r.saveErr != nil {
		return r.saveErr
	}
	r.calls = append(r.calls, "Save")
	r.saved = append(r.saved, d)
	return nil
}

// GetByReleaseNode returns the most recently Saved row matching nodeID,
// mirroring production's within-transaction read-after-write (SettleNodeTerminal
// fetches the just-settled node right after the dispatcher Saves its terminal
// outcome). A miss returns sql.ErrNoRows, matching the real repository's
// contract — it never returns (nil, nil).
func (r *fakeDeploymentRepo) GetByReleaseNode(_ context.Context, _ model.ReleaseCheckKey, nodeID string, _ model.Mode) (*model.Deployment, error) {
	for i := len(r.saved) - 1; i >= 0; i-- {
		if r.saved[i].NodeID() == nodeID {
			return r.saved[i], nil
		}
	}
	return nil, sql.ErrNoRows
}
func (r *fakeDeploymentRepo) PendingValidationCount(context.Context, model.ReleaseCheckKey, model.Mode) (int, error) {
	r.calls = append(r.calls, "PendingValidationCount")
	return r.pending, r.pendingErr
}
func (r *fakeDeploymentRepo) ListValidationResults(context.Context, model.ReleaseCheckKey, model.Mode) ([]*model.Deployment, error) {
	return r.results, r.resultsErr
}
func (r *fakeDeploymentRepo) ListValidationByRelease(context.Context, model.ReleaseCheckKey, model.Mode) ([]*model.Deployment, error) {
	return nil, nil
}

var _ repository.DeploymentRepository = (*fakeDeploymentRepo)(nil)

type fakeAggRepo struct {
	won        bool
	claimErr   error
	claimCalls int
	lockErr    error
	lockCalls  int
	// calls records the ordered sequence of method names so tests can assert
	// LockRelease precedes ClaimEmission.
	calls []string
}

func (r *fakeAggRepo) LockRelease(context.Context, model.ReleaseCheckKey, model.Mode) error {
	r.lockCalls++
	r.calls = append(r.calls, "LockRelease")
	return r.lockErr
}

func (r *fakeAggRepo) ClaimEmission(context.Context, model.ReleaseCheckKey, model.Mode, time.Time) (bool, error) {
	r.claimCalls++
	r.calls = append(r.calls, "ClaimEmission")
	return r.won, r.claimErr
}

var _ repository.ValidationAggregateRepository = (*fakeAggRepo)(nil)

type fakeOutboxRepo struct {
	created   []*outbox.Entry
	createErr error
}

func (r *fakeOutboxRepo) Create(_ context.Context, e *outbox.Entry) error {
	if r.createErr != nil {
		return r.createErr
	}
	r.created = append(r.created, e)
	return nil
}
func (r *fakeOutboxRepo) GetPendingBatch(context.Context, int) ([]*outbox.Entry, error) {
	return nil, nil
}
func (r *fakeOutboxRepo) MarkProcessed(context.Context, uuid.UUID) error        { return nil }
func (r *fakeOutboxRepo) MarkProcessedBatch(context.Context, []uuid.UUID) error { return nil }
func (r *fakeOutboxRepo) MarkFailed(context.Context, uuid.UUID, string) error   { return nil }
func (r *fakeOutboxRepo) IncrementRetry(context.Context, uuid.UUID) error       { return nil }

var _ outbox.Repository = (*fakeOutboxRepo)(nil)

// legDispatcher is a dispatcher that hands legs and tasks' attempts to the
// worker.
func legDispatcher() *Dispatcher {
	return &Dispatcher{
		worker:  &WorkerPath{StartTimeout: 15 * time.Minute},
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		backoff: model.BackoffPolicy{Base: time.Second, Cap: time.Minute},
		now:     time.Now,
	}
}

func deployableValidation() command.ValidationDeployTask {
	return command.ValidationDeployTask{
		TenantID:  "acme",
		ReleaseID: "rel_1", NodeID: "node_1", ProjectName: "dbt",
		SchemaName: "public", TableName: "orders", NodeType: "dbt-model",
		ImageTag: "sha-abc", JobName: "validate-public-orders",
		CandidateSchema: "_cand_rel_1",
	}
}

// chainDeploymentRepo is a map-backed DeploymentRepository whose Save writes back
// into the same map ListValidationByRelease reads — so a node failed during
// dispatch and its descendants skipped by SettleNodeTerminal are all visible to
// the aggregate count, matching production's within-transaction consistency.
type chainDeploymentRepo struct {
	nodes map[string]*model.Deployment // keyed by nodeID
}

func newChainDeploymentRepo(chain ...*model.Deployment) *chainDeploymentRepo {
	m := make(map[string]*model.Deployment, len(chain))
	for _, d := range chain {
		m[d.NodeID()] = d
	}
	return &chainDeploymentRepo{nodes: m}
}

func (r *chainDeploymentRepo) Add(context.Context, *model.Deployment) error { return nil }
func (r *chainDeploymentRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *chainDeploymentRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *chainDeploymentRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *chainDeploymentRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *chainDeploymentRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *chainDeploymentRepo) Save(_ context.Context, d *model.Deployment) error {
	r.nodes[d.NodeID()] = d
	return nil
}
func (r *chainDeploymentRepo) GetByReleaseNode(_ context.Context, _ model.ReleaseCheckKey, nodeID string, _ model.Mode) (*model.Deployment, error) {
	return r.nodes[nodeID], nil
}
func (r *chainDeploymentRepo) PendingValidationCount(context.Context, model.ReleaseCheckKey, model.Mode) (int, error) {
	count := 0
	for _, d := range r.nodes {
		if !d.HasOutcome() {
			count++
		}
	}
	return count, nil
}
func (r *chainDeploymentRepo) ListValidationResults(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	out := make([]*model.Deployment, 0, len(r.nodes))
	for _, d := range r.nodes {
		out = append(out, d)
	}
	return out, nil
}
func (r *chainDeploymentRepo) ListValidationByRelease(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	out := make([]*model.Deployment, 0, len(r.nodes))
	for _, d := range r.nodes {
		out = append(out, d)
	}
	return out, nil
}
func (r *chainDeploymentRepo) statusOf(nodeID string) model.Status {
	if d, ok := r.nodes[nodeID]; ok {
		return d.Status()
	}
	return ""
}

var _ repository.DeploymentRepository = (*chainDeploymentRepo)(nil)

// validationNodeFor builds a validation deployment for (releaseID, nodeID) with
// the given upstreams; hasUpstreams seeds it blocked when ups is non-empty.
func validationNodeFor(releaseID, nodeID string, ups ...string) *model.Deployment {
	cmd := command.ValidationDeployTask{
		TenantID:        "acme",
		ReleaseID:       releaseID,
		NodeID:          nodeID,
		ProjectName:     "dbt",
		SchemaName:      "public",
		TableName:       nodeID,
		NodeType:        "dbt-model",
		ImageTag:        "sha-abc",
		JobName:         "validate-" + nodeID,
		CandidateSchema: "_cand_" + releaseID,
		UpstreamNodeIDs: ups,
	}
	return model.NewValidationDeployment(cmd, nil, time.Now(), len(ups) > 0)
}

// Bug A: a validation node that fails AT dispatch must skip its blocked
// descendants and emit the (failed) aggregate. Before the fix the dispatcher
// only ran the aggregate gate, leaving B blocked forever so the count never
// reached 0 and validation.completed never fired.
func TestDispatcher_DispatchValidation_FailAtDispatch_SkipsDescendant_EmitsAggregate(t *testing.T) {
	d := legDispatcher()

	// A is not deployable (empty command); B is blocked downstream of A.
	a := model.NewValidationDeployment(command.ValidationDeployTask{
		TenantID:  "acme",
		ReleaseID: "rel_1", NodeID: "node_a",
	}, nil, time.Now(), false)
	require.False(t, a.IsDeployable())
	b := validationNodeFor("rel_1", "node_b", "node_a")
	require.Equal(t, model.StatusBlocked, b.Status())

	repo := newChainDeploymentRepo(a, b)
	outboxRepo := &fakeOutboxRepo{}
	agg := &fakeAggRepo{won: true}

	require.NoError(t, a.Reserve())
	_, err := d.dispatchLeg(context.Background(), repo, outboxRepo, agg, nil, a)
	require.NoError(t, err)

	assert.Equal(t, model.StatusFailed, repo.statusOf("node_a"), "A failed at dispatch")
	assert.Equal(t, "failed", repo.nodes["node_a"].Outcome())
	assert.Equal(t, model.StatusSkipped, repo.statusOf("node_b"), "B skipped — its only upstream A failed")

	// SettleNodeTerminal writes the per-node projection for node_a, then a per-node
	// projection for node_b (which was skipped by the propagation and never settles
	// on its own — it still needs a projection so the read model is complete), then
	// (no nodes left pending) the aggregate.
	require.Len(t, outboxRepo.created, 3, "node_a projection + node_b skip projection + validation.completed aggregate emitted")
	assert.Equal(t, streams.ValidationResultV1, outboxRepo.created[0].StreamName)
	assert.Equal(t, streams.ValidationResultV1, outboxRepo.created[1].StreamName)
	assert.Equal(t, streams.ValidationResultV1, outboxRepo.created[2].StreamName)

	var skipProjection map[string]any
	require.NoError(t, json.Unmarshal(legRowBody(t, outboxRepo.created[1]), &skipProjection))
	assert.Equal(t, "node_b", skipProjection["node_id"])
	assert.Equal(t, "skipped", skipProjection["status"], "the skipped descendant projects status skipped")
}

// --- Task 14: aggregate-emit gate (validation.EmitValidationAggregateIfComplete) -

// emitAggregate runs the shared per-release aggregate-emit gate directly. The
// dispatcher's fail-at-dispatch path reaches it via SettleNodeTerminal; these
// tests exercise the gate's count -> lock -> claim -> emit logic in isolation.
func emitAggregate(repo repository.DeploymentRepository, outboxRepo outbox.Repository, agg repository.ValidationAggregateRepository, releaseID string, now time.Time) error {
	return validation.EmitValidationAggregateIfComplete(
		context.Background(), repo, outboxRepo, agg, validation.DedupNamespace, model.ReleaseCheckKey{TenantID: "acme", ReleaseID: releaseID}, now)
}

// legRowBody returns the JSON body of a leg result row, which stores it under
// the tenant of the leg's deployments.
func legRowBody(t *testing.T, e *outbox.Entry) []byte {
	t.Helper()
	tenantID, body, err := outbox.UnwrapTenant(e.Payload)
	require.NoError(t, err)
	require.Equal(t, "acme", tenantID)
	return body
}

func recordedResult(t *testing.T, nodeID, outcome, logURI string) *model.Deployment {
	t.Helper()
	cmd := deployableValidation()
	cmd.NodeID = nodeID
	now := time.Now()
	d := model.NewValidationDeployment(cmd, nil, now, false)
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, now))
	require.NoError(t, d.RecordOutcome(outcome, logURI, "", "", now))
	return d
}

func TestMaybeEmit_NoOpWhenPendingRemain(t *testing.T) {
	repo := &fakeDeploymentRepo{pending: 2}
	agg := &fakeAggRepo{won: true}
	outboxRepo := &fakeOutboxRepo{}

	require.NoError(t, emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now()))

	assert.Equal(t, 0, agg.claimCalls, "no claim while nodes remain pending")
	assert.Empty(t, outboxRepo.created, "no emission while pending")
}

func TestMaybeEmit_EmitsAggregateOk_WhenAllOutcomesOk(t *testing.T) {
	repo := &fakeDeploymentRepo{
		pending: 0,
		results: []*model.Deployment{
			recordedResult(t, "node_a", "ok", "s3://logs/a"),
			recordedResult(t, "node_b", "ok", ""),
		},
	}
	agg := &fakeAggRepo{won: true}
	outboxRepo := &fakeOutboxRepo{}

	require.NoError(t, emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now()))

	require.Len(t, outboxRepo.created, 1)
	e := outboxRepo.created[0]
	assert.Equal(t, "release", e.AggregateType)
	assert.Equal(t, "validation_completed", e.EventType)
	assert.Equal(t, streams.ValidationResultV1, e.StreamName)

	// The terminal validation.result:v1 (kind=complete) row carries the decision
	// and every node's result, its log included.
	var payload struct {
		ReleaseID       string `json:"release_id"`
		AggregateStatus string `json:"aggregate_status"`
		PerNode         []struct {
			NodeID    string `json:"node_id"`
			Status    string `json:"status"`
			DBTLogURI string `json:"dbt_log_uri"`
		} `json:"per_node"`
	}
	require.NoError(t, json.Unmarshal(legRowBody(t, e), &payload))
	assert.Equal(t, "rel_1", payload.ReleaseID)
	assert.Equal(t, "ok", payload.AggregateStatus)
	require.Len(t, payload.PerNode, 2)
	assert.Equal(t, "node_a", payload.PerNode[0].NodeID)
	assert.Equal(t, "ok", payload.PerNode[0].Status)
	assert.Equal(t, "s3://logs/a", payload.PerNode[0].DBTLogURI)
	assert.Equal(t, "node_b", payload.PerNode[1].NodeID)
}

func TestMaybeEmit_EmitsAggregateFailed_WhenAnyOutcomeFailed(t *testing.T) {
	repo := &fakeDeploymentRepo{
		pending: 0,
		results: []*model.Deployment{
			recordedResult(t, "node_a", "ok", "s3://logs/a"),
			recordedResult(t, "node_b", "failed", "s3://logs/b"),
		},
	}
	agg := &fakeAggRepo{won: true}
	outboxRepo := &fakeOutboxRepo{}

	require.NoError(t, emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now()))

	require.Len(t, outboxRepo.created, 1)
	var payload struct {
		AggregateStatus string `json:"aggregate_status"`
	}
	require.NoError(t, json.Unmarshal(legRowBody(t, outboxRepo.created[0]), &payload))
	assert.Equal(t, "failed", payload.AggregateStatus, "any failed node => aggregate failed")
}

func TestMaybeEmit_SentinelClaimReturnsFalse_NoDuplicateOutboxRow(t *testing.T) {
	repo := &fakeDeploymentRepo{pending: 0, results: []*model.Deployment{recordedResult(t, "node_a", "ok", "")}}
	agg := &fakeAggRepo{won: false} // another caller already emitted
	outboxRepo := &fakeOutboxRepo{}

	require.NoError(t, emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now()))

	assert.Equal(t, 1, agg.claimCalls, "claim attempted")
	assert.Empty(t, outboxRepo.created, "claim lost => no duplicate outbox row")
}

// I1: the per-release advisory lock must be taken BEFORE the pending count and
// the sentinel claim, so the count->claim->emit sequence is serialized per
// release. The fake records call order; LockRelease must come first.
func TestMaybeEmit_LocksReleaseBeforeClaiming(t *testing.T) {
	repo := &fakeDeploymentRepo{pending: 0, results: []*model.Deployment{recordedResult(t, "node_a", "ok", "")}}
	agg := &fakeAggRepo{won: true}
	outboxRepo := &fakeOutboxRepo{}

	require.NoError(t, emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now()))

	assert.Equal(t, 1, agg.lockCalls, "lock taken exactly once")
	require.GreaterOrEqual(t, len(agg.calls), 2)
	assert.Equal(t, "LockRelease", agg.calls[0], "lock must precede the sentinel claim")
	idxLock, idxClaim := -1, -1
	for i, c := range agg.calls {
		if c == "LockRelease" && idxLock == -1 {
			idxLock = i
		}
		if c == "ClaimEmission" && idxClaim == -1 {
			idxClaim = i
		}
	}
	require.NotEqual(t, -1, idxClaim, "claim attempted")
	assert.Less(t, idxLock, idxClaim, "LockRelease ordered before ClaimEmission")
}

// I1: the lock is taken even when nodes remain pending (the gate must serialize
// before reading the count), and a lock error aborts the gate before any claim.
func TestMaybeEmit_LockErrorAbortsBeforeClaim(t *testing.T) {
	repo := &fakeDeploymentRepo{pending: 0, results: []*model.Deployment{recordedResult(t, "node_a", "ok", "")}}
	agg := &fakeAggRepo{won: true, lockErr: errors.New("lock failed")}
	outboxRepo := &fakeOutboxRepo{}

	err := emitAggregate(repo, outboxRepo, agg, "rel_1", time.Now())

	require.Error(t, err)
	assert.Equal(t, 0, agg.claimCalls, "lock failure aborts before any claim")
	assert.Empty(t, outboxRepo.created, "no emission when the lock cannot be taken")
}

// A task's attempt whose command cannot be read is reported failed, with its
// report alone, before any worker is looked for.
func TestDispatcher_NormalProduction_NonDeployable_ReportsTheAttemptFailed(t *testing.T) {
	d := legDispatcher()
	repo := &fakeDeploymentRepo{}
	outboxRepo := &fakeOutboxRepo{}

	// Non-deployable: empty JobName, no Mode set (normal production).
	cmd := command.DeployTask{
		TenantID: "default", TaskID: uuid.New().String(), RunID: uuid.New().String(),
	}
	dep := model.NewDeployment(cmd, nil, time.Now())
	require.False(t, dep.IsDeployable())

	require.NoError(t, dep.Reserve())
	handed, err := d.assignToWorker(context.Background(), repo, outboxRepo, nil, dep)
	require.NoError(t, err)
	assert.Nil(t, handed, "no worker is told of anything")

	assert.NotEmpty(t, outboxRepo.created, "normal production must report the failed attempt")
	eventTypes := make([]string, 0, len(outboxRepo.created))
	for _, e := range outboxRepo.created {
		eventTypes = append(eventTypes, e.EventType)
	}
	assert.Equal(t, []string{event.EventTypeTaskStatusReport}, eventTypes, "production failure writes its report only")
}

func (*fakeDeploymentRepo) AddAttempt(context.Context, *model.Deployment) (bool, error) {
	panic("AddAttempt not used by these tests")
}
func (*fakeDeploymentRepo) LoadByTaskAttempt(context.Context, string, int) (*model.Deployment, bool, error) {
	panic("LoadByTaskAttempt not used by these tests")
}
func (*fakeDeploymentRepo) HasAttemptAfter(context.Context, string, int) (bool, error) {
	panic("HasAttemptAfter not used by these tests")
}

func (*chainDeploymentRepo) AddAttempt(context.Context, *model.Deployment) (bool, error) {
	panic("AddAttempt not used by these tests")
}
func (*chainDeploymentRepo) LoadByTaskAttempt(context.Context, string, int) (*model.Deployment, bool, error) {
	panic("LoadByTaskAttempt not used by these tests")
}
func (*chainDeploymentRepo) HasAttemptAfter(context.Context, string, int) (bool, error) {
	panic("HasAttemptAfter not used by these tests")
}

func (r *fakeDeploymentRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *fakeDeploymentRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *chainDeploymentRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *chainDeploymentRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *fakeDeploymentRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *fakeDeploymentRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *chainDeploymentRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *chainDeploymentRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *fakeDeploymentRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *fakeDeploymentRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}

func (r *chainDeploymentRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *chainDeploymentRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}
