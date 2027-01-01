package validation_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/repository"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- chain-backed fakes ----------------------------------------------------

// chainDepRepo is a map-backed DeploymentRepository: Save writes back into the
// same map ListValidationByRelease reads, so a Save made during propagation is
// visible to the subsequent aggregate count — matching production's
// within-transaction read-after-write. It records the ordered sequence of
// mutating/reading calls so a test can assert ordering relative to the lock.
type chainDepRepo struct {
	nodes map[string]*model.Deployment // keyed by nodeID
	calls *callLog
}

func newChainDepRepo(log *callLog, chain ...*model.Deployment) *chainDepRepo {
	m := make(map[string]*model.Deployment, len(chain))
	for _, d := range chain {
		m[d.NodeID()] = d
	}
	return &chainDepRepo{nodes: m, calls: log}
}

func (r *chainDepRepo) Add(context.Context, *model.Deployment) error { return nil }
func (r *chainDepRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *chainDepRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *chainDepRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *chainDepRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *chainDepRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *chainDepRepo) Save(_ context.Context, d *model.Deployment) error {
	r.calls.record("Save")
	r.nodes[d.NodeID()] = d
	return nil
}
func (r *chainDepRepo) GetByReleaseNode(_ context.Context, _ model.ReleaseCheckKey, nodeID string, _ model.Mode) (*model.Deployment, error) {
	return r.nodes[nodeID], nil
}
func (r *chainDepRepo) PendingValidationCount(context.Context, model.ReleaseCheckKey, model.Mode) (int, error) {
	// Mirrors the production query (deployments_repository.go PendingValidationCount):
	// every row whose outcome is not yet recorded, whatever its status.
	count := 0
	for _, d := range r.nodes {
		if !d.HasOutcome() {
			count++
		}
	}
	return count, nil
}
func (r *chainDepRepo) ListValidationResults(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	out := make([]*model.Deployment, 0, len(r.nodes))
	for _, d := range r.nodes {
		out = append(out, d)
	}
	return out, nil
}
func (r *chainDepRepo) ListValidationByRelease(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	out := make([]*model.Deployment, 0, len(r.nodes))
	for _, d := range r.nodes {
		out = append(out, d)
	}
	return out, nil
}

func (r *chainDepRepo) statusOf(nodeID string) model.Status {
	if d, ok := r.nodes[nodeID]; ok {
		return d.Status()
	}
	return ""
}

var _ repository.DeploymentRepository = (*chainDepRepo)(nil)

// callLog is a shared ordered recorder so a test can assert LockRelease precedes
// any Save/ClaimEmission.
type callLog struct {
	events []string
}

func (l *callLog) record(name string) { l.events = append(l.events, name) }

func (l *callLog) firstIndexOf(name string) int {
	for i, e := range l.events {
		if e == name {
			return i
		}
	}
	return -1
}

// orderedAggRepo records LockRelease/ClaimEmission into the shared callLog.
type orderedAggRepo struct {
	won bool
	log *callLog
}

func (r *orderedAggRepo) LockRelease(context.Context, model.ReleaseCheckKey, model.Mode) error {
	r.log.record("LockRelease")
	return nil
}
func (r *orderedAggRepo) ClaimEmission(context.Context, model.ReleaseCheckKey, model.Mode, time.Time) (bool, error) {
	r.log.record("ClaimEmission")
	return r.won, nil
}

var _ repository.ValidationAggregateRepository = (*orderedAggRepo)(nil)

// --- builders --------------------------------------------------------------

func validationNode(t *testing.T, releaseID, nodeID string, status model.Status, ups ...string) *model.Deployment {
	t.Helper()
	cmd := command.ValidationDeployTask{
		TenantID:        legTenant,
		ReleaseID:       releaseID,
		NodeID:          nodeID,
		ProjectName:     "dbt",
		SchemaName:      "public",
		TableName:       nodeID,
		NodeType:        "dbt-model",
		ImageTag:        "sha-test",
		JobName:         "validate-" + nodeID,
		CandidateSchema: "_cand_" + releaseID,
		UpstreamNodeIDs: ups,
	}
	now := time.Now()
	hasUpstreams := len(ups) > 0
	d := model.NewValidationDeployment(cmd, nil, now, hasUpstreams)
	switch status {
	case model.StatusReserved:
		require.NoError(t, d.Reserve(), "seed %s reserved", nodeID)
	case model.StatusRunning:
		require.NoError(t, d.Reserve(), "seed %s reserved", nodeID)
		require.NoError(t, handToWorker(d, now), "seed %s started", nodeID)
		_, err := d.MarkRunning()
		require.NoError(t, err, "seed %s running", nodeID)
	case model.StatusBlocked:
		// NewValidationDeployment with hasUpstreams=true is already blocked.
	case model.StatusPending:
		// Default for hasUpstreams=false.
	}
	return d
}

// markOk drives a running node to a terminal ok outcome (records it back).
func markOk(t *testing.T, d *model.Deployment) {
	t.Helper()
	require.NoError(t, d.RecordOutcome("ok", "", "", "", time.Now()))
}

// --- tests -----------------------------------------------------------------

// (a) SettleNodeTerminal with a failed node skips its transitive blocked
// descendants and, once nothing remains pending, emits a failed aggregate.
func TestSettleNodeTerminal_FailureSkipsTransitiveDescendants_EmitsFailedAggregate(t *testing.T) {
	log := &callLog{}
	a1 := validationNode(t, "rel", "a1", model.StatusReserved)
	require.NoError(t, a1.FailLegBeforeStart("boom", time.Now())) // a1 already terminal failed
	a2 := validationNode(t, "rel", "a2", model.StatusBlocked, "a1")
	a3 := validationNode(t, "rel", "a3", model.StatusBlocked, "a2")
	repo := newChainDepRepo(log, a1, a2, a3)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	err := validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel"), "a1", "failed", time.Now())
	require.NoError(t, err)

	assert.Equal(t, model.StatusSkipped, repo.statusOf("a2"), "a2 skipped — upstream a1 failed")
	assert.Equal(t, model.StatusSkipped, repo.statusOf("a3"), "a3 transitively skipped")

	require.NotNil(t, outboxRepo.last, "validation.completed emitted once nothing pending")
	assert.Contains(t, string(outboxRepo.last.Payload), `"aggregate_status":"failed"`)
}

// (b) SettleNodeTerminal takes the per-release lock BEFORE any propagation or
// emit (guards Bug B): LockRelease must be the first recorded event and must
// precede any Save.
func TestSettleNodeTerminal_LocksBeforePropagationAndEmit(t *testing.T) {
	log := &callLog{}
	a1 := validationNode(t, "rel", "a1", model.StatusReserved)
	require.NoError(t, a1.FailLegBeforeStart("boom", time.Now()))
	a2 := validationNode(t, "rel", "a2", model.StatusBlocked, "a1")
	repo := newChainDepRepo(log, a1, a2)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel"), "a1", "failed", time.Now()))

	require.NotEmpty(t, log.events)
	assert.Equal(t, "LockRelease", log.events[0], "lock taken before any propagation/emit work")

	lockIdx := log.firstIndexOf("LockRelease")
	saveIdx := log.firstIndexOf("Save")
	claimIdx := log.firstIndexOf("ClaimEmission")
	require.GreaterOrEqual(t, saveIdx, 0, "propagation saved the skipped descendant")
	assert.Less(t, lockIdx, saveIdx, "LockRelease precedes the first Save")
	require.GreaterOrEqual(t, claimIdx, 0, "claim attempted")
	assert.Less(t, lockIdx, claimIdx, "LockRelease precedes ClaimEmission")
}

// (c) Multi-upstream convergence under sequential settles: c with ups=[a1,b1]
// stays blocked after a1 settles ok, and unblocks only after b1 also settles ok.
// This is the serialized equivalent of the concurrent race: the second settle,
// under the lock, observes the first settle's committed outcome.
func TestSettleNodeTerminal_MultiUpstreamConvergesSequentially(t *testing.T) {
	log := &callLog{}
	a1 := validationNode(t, "rel", "a1", model.StatusRunning)
	b1 := validationNode(t, "rel", "b1", model.StatusRunning)
	c := validationNode(t, "rel", "c", model.StatusBlocked, "a1", "b1")
	repo := newChainDepRepo(log, a1, b1, c)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	// a1 reaches a terminal ok outcome and settles. c must stay blocked: b1 has no
	// outcome yet.
	markOk(t, a1)
	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel"), "a1", "ok", time.Now()))
	assert.Equal(t, model.StatusBlocked, repo.statusOf("c"), "c blocked — b1 not yet ok")

	// b1 reaches a terminal ok outcome and settles. Now both upstreams are ok, so
	// the settle's propagation unblocks c to pending.
	markOk(t, b1)
	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel"), "b1", "ok", time.Now()))
	assert.Equal(t, model.StatusPending, repo.statusOf("c"), "c unblocked once both upstreams ok")
}

// (d) SettleNodeTerminal writes a per-node validation.result:v1 (kind=node)
// projection row for the just-settled node, in addition to advancing the gate. node.b is
// still pending, so the aggregate does NOT fire — the only outbox row produced
// is the per-node projection, and its payload carries this node's outcome.
func TestSettleNodeTerminal_EmitsPerNodeProjectionRow(t *testing.T) {
	log := &callLog{}
	a := validationNode(t, "rel-1", "node.a", model.StatusRunning)
	require.NoError(t, a.RecordOutcome("ok", "s3://logs/a.txt", "", "", time.Now()))
	b := validationNode(t, "rel-1", "node.b", model.StatusPending)
	repo := newChainDepRepo(log, a, b)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	err := validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel-1"), "node.a", "ok", time.Now())
	require.NoError(t, err)

	require.NotNil(t, outboxRepo.last, "expected a per-node projection outbox row")
	assert.Equal(t, validation.EventTypeValidationNodeResult, outboxRepo.last.EventType)
	assert.Equal(t, streams.ValidationResultV1, outboxRepo.last.StreamName)
	assert.NotEqual(t, uuid.Nil, outboxRepo.last.AggregateID, "per-node row gets its own generated aggregate_id")
	assert.NotEqual(t, uuid.NewSHA1(validation.DedupNamespace, []byte("release:rel-1")), outboxRepo.last.AggregateID,
		"per-node row does not share the terminal row's deterministic aggregate_id")

	var p map[string]any
	require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.last), &p))
	assert.Equal(t, "node", p["kind"])
	assert.Equal(t, "rel-1", p["release_id"])
	assert.Equal(t, "node.a", p["node_id"])
	assert.Equal(t, "ok", p["status"])
	assert.Equal(t, "validation", p["stage"])
	assert.Equal(t, "s3://logs/a.txt", p["dbt_log_uri"])
}

// A settled node whose attempt wrote its log to the customer's bucket names
// the attempt (attempt_id) on its row, so its log can be read through the
// worker; a skipped node, which never ran, names none.
func TestSettleNodeTerminal_PerNodeRowNamesTheAttemptWhoseLogTheBucketHolds(t *testing.T) {
	a := validationNode(t, "rel-1", "node.a", model.StatusRunning)
	a.Observe(model.AttemptFacts{CustomerLog: "s3://acme-logs/continuo-logs/val-a/a/dbt-job.log", CustomerLogComplete: true})
	require.NoError(t, a.RecordOutcome("ok", "", "", "", time.Now()))
	b := validationNode(t, "rel-1", "node.b", model.StatusPending)
	outboxRepo := &captureOutbox{}

	require.NoError(t, validation.SettleNodeTerminal(context.Background(), newChainDepRepo(&callLog{}, a, b), outboxRepo,
		&orderedAggRepo{won: true, log: &callLog{}}, validation.DedupNamespace, legCheck("rel-1"), "node.a", "ok", time.Now()))

	require.NotNil(t, outboxRepo.last)
	var p map[string]any
	require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.last), &p))
	assert.Equal(t, a.ID().String(), p["attempt_id"])
	assert.NotContains(t, p, "dbt_log_uri", "continuo keeps no copy of a succeeded node's log")
}

// A settled node's per-node row carries what its Job warned about, of a node
// that passed and of one that failed; a node with no warning has no list.
func TestSettleNodeTerminal_PerNodeRowCarriesTheNodesWarnings(t *testing.T) {
	warnings := []string{"node.a.total: the SQL gives a number with no size, the contract allows decimal(7,2). Write decimal(38,2) in the contract."}
	for _, outcome := range []string{"ok", "failed"} {
		t.Run(outcome, func(t *testing.T) {
			a := validationNode(t, "rel-1", "node.a", model.StatusRunning)
			a.Observe(model.AttemptFacts{Warnings: warnings})
			require.NoError(t, a.RecordOutcome(outcome, "", "", "", time.Now()))
			b := validationNode(t, "rel-1", "node.b", model.StatusRunning)
			markOk(t, b)
			repo, outboxRepo := newChainDepRepo(&callLog{}, a, b, validationNode(t, "rel-1", "node.z", model.StatusPending)), &captureOutbox{}
			agg := &orderedAggRepo{won: true, log: &callLog{}}

			row := func(node, outcome string) map[string]any {
				require.NoError(t, validation.SettleNodeTerminal(context.Background(), repo, outboxRepo, agg,
					validation.DedupNamespace, legCheck("rel-1"), node, outcome, time.Now()))
				var p map[string]any
				require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.last), &p))
				require.Equal(t, node, p["node_id"])
				return p
			}
			assert.Equal(t, []any{warnings[0]}, row("node.a", outcome)["warnings"])
			assert.NotContains(t, row("node.b", "ok"), "warnings")
		})
	}
}

// A settled node's per-node row carries the time its Job ran, from creation to
// the recorded outcome, in whole milliseconds.
func TestSettleNodeTerminal_PerNodeRowCarriesTheRunDuration(t *testing.T) {
	log := &callLog{}
	a := validationNode(t, "rel-1", "node.a", model.StatusRunning)
	require.NoError(t, a.RecordOutcome("ok", "", "", "", a.DeployedAt().Add(2*time.Second)))
	b := validationNode(t, "rel-1", "node.b", model.StatusPending)
	repo := newChainDepRepo(log, a, b)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel-1"), "node.a", "ok", time.Now()))

	require.NotNil(t, outboxRepo.last)
	var p map[string]any
	require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.last), &p))
	assert.Equal(t, "node.a", p["node_id"])
	assert.Equal(t, float64(2000), p["duration_ms"])
}

// A node that failed before its Job was created has no start to measure from,
// and one whose outcome is stamped before its start (clock skew between
// replicas) has no meaningful duration; neither row carries duration_ms.
func TestSettleNodeTerminal_PerNodeRowOmitsAnUnmeasurableDuration(t *testing.T) {
	skewed := validationNode(t, "rel-1", "node.s", model.StatusRunning)
	require.NoError(t, skewed.RecordOutcome("ok", "", "", "", skewed.DeployedAt().Add(-3*time.Second)))
	neverStarted := validationNode(t, "rel-1", "node.n", model.StatusReserved)
	require.NoError(t, neverStarted.FailLegBeforeStart("not deployable", time.Now()))

	for _, tc := range []struct {
		name    string
		node    *model.Deployment
		outcome string
	}{
		{"failed before its Job was created", neverStarted, "failed"},
		{"outcome stamped before the start", skewed, "ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &callLog{}
			repo := newChainDepRepo(log, tc.node, validationNode(t, "rel-1", "node.z", model.StatusPending))
			outboxRepo := &captureOutbox{}
			agg := &orderedAggRepo{won: true, log: log}

			require.NoError(t, validation.SettleNodeTerminal(
				context.Background(), repo, outboxRepo, agg,
				validation.DedupNamespace, legCheck("rel-1"), tc.node.NodeID(), tc.outcome, time.Now()))

			var found bool
			for _, e := range outboxRepo.all {
				if e.EventType != validation.EventTypeValidationNodeResult {
					continue
				}
				var p map[string]any
				require.NoError(t, json.Unmarshal(legResultBody(t, e), &p))
				if p["node_id"] != tc.node.NodeID() {
					continue
				}
				found = true
				assert.NotContains(t, p, "duration_ms")
			}
			assert.True(t, found, "the settled node's per-node row was emitted")
		})
	}
}

// (e) A failing settle skips its transitive blocked descendants, and each skipped
// node — which never runs through SettleNodeTerminal on its own — MUST still get a
// per-node validation.result:v1 (kind=node) projection row emitted for it (status
// "skipped", no URIs), so the release shows every node that will not run while the
// rest of the leg still does.
func TestSettleNodeTerminal_FailureEmitsSkippedProjectionForDescendants(t *testing.T) {
	log := &callLog{}
	a1 := validationNode(t, "rel", "a1", model.StatusReserved)
	require.NoError(t, a1.FailLegBeforeStart("boom", time.Now())) // a1 terminal failed
	a2 := validationNode(t, "rel", "a2", model.StatusBlocked, "a1")
	a3 := validationNode(t, "rel", "a3", model.StatusBlocked, "a2")
	repo := newChainDepRepo(log, a1, a2, a3)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	err := validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel"), "a1", "failed", time.Now())
	require.NoError(t, err)

	assert.Equal(t, model.StatusSkipped, repo.statusOf("a2"), "a2 skipped — upstream a1 failed")
	assert.Equal(t, model.StatusSkipped, repo.statusOf("a3"), "a3 transitively skipped")

	// Collect every per-node projection row by node_id.
	perNode := map[string]map[string]any{}
	seenAggIDs := map[uuid.UUID]bool{}
	for _, e := range outboxRepo.all {
		if e.EventType != validation.EventTypeValidationNodeResult {
			continue
		}
		assert.Equal(t, streams.ValidationResultV1, e.StreamName)
		assert.False(t, seenAggIDs[e.AggregateID], "each per-node row gets its own distinct aggregate_id")
		seenAggIDs[e.AggregateID] = true
		var p map[string]any
		require.NoError(t, json.Unmarshal(legResultBody(t, e), &p))
		assert.Equal(t, "node", p["kind"])
		perNode[p["node_id"].(string)] = p
	}

	// The completed (failed) node and both skipped descendants each get a row.
	require.Contains(t, perNode, "a1", "completed node projection emitted")
	require.Contains(t, perNode, "a2", "skipped descendant a2 projection emitted")
	require.Contains(t, perNode, "a3", "skipped descendant a3 projection emitted")

	assert.Equal(t, "skipped", perNode["a2"]["status"], "a2 reported as skipped")
	assert.Equal(t, "skipped", perNode["a3"]["status"], "a3 reported as skipped")
	assert.Equal(t, "validation", perNode["a2"]["stage"])
	// Skipped nodes never ran, so they carry no dbt log / run-results pointers.
	_, hasLog := perNode["a2"]["dbt_log_uri"]
	assert.False(t, hasLog, "skipped node carries no dbt_log_uri")
	_, hasRR := perNode["a2"]["run_results_uri"]
	assert.False(t, hasRR, "skipped node carries no run_results_uri")
	assert.NotContains(t, perNode["a2"], "attempt_id", "a skipped node never ran, so it names no attempt")
	for _, id := range []string{"a2", "a3"} {
		assert.NotContains(t, perNode[id], "duration_ms", "skipped node %s never ran, so it carries no duration", id)
	}
}

// (f) Per-node projection rows each get a distinct, randomly generated
// aggregate_id — never the terminal row's deterministic
// uuid.NewSHA1(namespace, "release:"+releaseID) id, and never each other's.
// The terminal ("kind":"complete") row keeps that deterministic id. Each
// per-node row is its own outbox lane, so a per-node row waiting out a retry
// holds back neither the other per-node rows nor the terminal.
func TestSettleNodeTerminal_PerNodeUsesDistinctAggregateID(t *testing.T) {
	log := &callLog{}
	a := validationNode(t, "rel-2", "node.a", model.StatusRunning)
	b := validationNode(t, "rel-2", "node.b", model.StatusRunning)
	repo := newChainDepRepo(log, a, b)
	outboxRepo := &captureOutbox{}
	agg := &orderedAggRepo{won: true, log: log}

	// Settle node.a first: node.b has no outcome recorded yet, so it still counts
	// as pending and only node.a's per-node row is emitted (no terminal yet).
	markOk(t, a)
	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel-2"), "node.a", "ok", time.Now()))

	// Settle node.b: its per-node row is emitted, and since nothing remains
	// pending the aggregate gate also fires the terminal row.
	markOk(t, b)
	require.NoError(t, validation.SettleNodeTerminal(
		context.Background(), repo, outboxRepo, agg,
		validation.DedupNamespace, legCheck("rel-2"), "node.b", "ok", time.Now()))

	wantTerminalAggID := uuid.NewSHA1(validation.DedupNamespace, []byte("release:"+legTenant+"/rel-2"))

	var nodeAggIDs []uuid.UUID
	var completeRows int
	for _, e := range outboxRepo.all {
		assert.Equal(t, streams.ValidationResultV1, e.StreamName)
		var p map[string]any
		require.NoError(t, json.Unmarshal(legResultBody(t, e), &p))
		switch p["kind"] {
		case "node":
			nodeAggIDs = append(nodeAggIDs, e.AggregateID)
		case "complete":
			completeRows++
			assert.Equal(t, wantTerminalAggID, e.AggregateID, "terminal row keeps the deterministic aggregate_id")
		}
	}

	require.Len(t, nodeAggIDs, 2, "one per-node row for node.a and one for node.b")
	assert.NotEqual(t, nodeAggIDs[0], nodeAggIDs[1], "per-node rows get distinct aggregate_ids from each other")
	assert.NotEqual(t, wantTerminalAggID, nodeAggIDs[0], "node.a's row does not share the terminal's aggregate_id")
	assert.NotEqual(t, wantTerminalAggID, nodeAggIDs[1], "node.b's row does not share the terminal's aggregate_id")
	assert.Equal(t, 1, completeRows, "one terminal row once nothing pending")
}

func (*chainDepRepo) AddAttempt(context.Context, *model.Deployment) (bool, error) {
	panic("AddAttempt not used by these tests")
}
func (*chainDepRepo) LoadByTaskAttempt(context.Context, string, int) (*model.Deployment, bool, error) {
	panic("LoadByTaskAttempt not used by these tests")
}
func (*chainDepRepo) HasAttemptAfter(context.Context, string, int) (bool, error) {
	panic("HasAttemptAfter not used by these tests")
}

func (r *chainDepRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *chainDepRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *chainDepRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *chainDepRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *chainDepRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *chainDepRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}

// A failed node's per-node row carries what its Job said of the failure (the
// runtime's result block, such as a seed check's refusal), so the release
// shows why; a node that passed carries none.
func TestSettleNodeTerminal_AFailedNodesRowCarriesItsFailureMessage(t *testing.T) {
	const refusal = "seed finance.fx_rates: a value does not fit its column's type: column code, line 3: 'EURO' is 4 characters long, longer than varchar(3) allows"
	failed := validationNode(t, "rel-1", "seed.fx", model.StatusRunning)
	failed.Observe(model.AttemptFacts{LogMessage: refusal})
	require.NoError(t, failed.RecordOutcome("failed", "", "", "", time.Now()))
	passed := validationNode(t, "rel-1", "node.ok", model.StatusRunning)
	passed.Observe(model.AttemptFacts{LogMessage: "a message of a passing Job"})
	require.NoError(t, passed.RecordOutcome("ok", "", "", "", time.Now()))

	for node, want := range map[string]any{"seed.fx": refusal, "node.ok": nil} {
		log := &callLog{}
		outboxRepo := &captureOutbox{}
		require.NoError(t, validation.SettleNodeTerminal(context.Background(), newChainDepRepo(log, failed, passed), outboxRepo,
			&orderedAggRepo{won: true, log: log}, validation.DedupNamespace, legCheck("rel-1"), node, map[string]string{"seed.fx": "failed", "node.ok": "ok"}[node], time.Now()))
		var p map[string]any
		require.NotEmpty(t, outboxRepo.all, node)
		require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.all[0]), &p), "the settled node's row comes first")
		assert.Equal(t, want, p["detail"], node)
	}
}

// A node whose Job failed before its runtime printed anything, such as at the
// worker's stage-in step, carries what the worker said of the failure.
func TestSettleNodeTerminal_ANodeThatFailedBeforeItsRuntimeCarriesTheWorkersMessage(t *testing.T) {
	const missing = "candidate_object_missing: the node's compiled SQL or validation spec is not stored where its release says"
	failed := validationNode(t, "rel-1", "seed.fx", model.StatusRunning)
	failed.Observe(model.AttemptFacts{Message: missing})
	require.NoError(t, failed.RecordOutcome("failed", "", "", "", time.Now()))

	log := &callLog{}
	outboxRepo := &captureOutbox{}
	require.NoError(t, validation.SettleNodeTerminal(context.Background(), newChainDepRepo(log, failed), outboxRepo,
		&orderedAggRepo{won: true, log: log}, validation.DedupNamespace, legCheck("rel-1"), "seed.fx", "failed", time.Now()))
	var p map[string]any
	require.NotEmpty(t, outboxRepo.all)
	require.NoError(t, json.Unmarshal(legResultBody(t, outboxRepo.all[0]), &p))
	assert.Equal(t, missing, p["detail"])
}

// The leg's complete row tells every node's result again, with the fields of the node's
// own row but the kind, stage and release that row is for. So a reader that gets the
// complete row before one of the nodes' rows misses nothing. The nodes are listed by
// their id, whatever order they ended in.
func TestSettleNodeTerminal_TheCompleteRowTellsEveryNodesResultAgain(t *testing.T) {
	warned := validationNode(t, "rel", "node.warned", model.StatusRunning)
	warned.Observe(model.AttemptFacts{Warnings: []string{"node.warned.total: the SQL gives a number with no size"},
		CustomerLog: "s3://acme-logs/continuo-logs/val-warned/a/dbt-job.log", CustomerLogComplete: true})
	require.NoError(t, warned.RecordOutcome("ok", "", "", "", warned.DeployedAt().Add(2*time.Second)))
	failed := validationNode(t, "rel", "node.failed", model.StatusRunning)
	failed.Observe(model.AttemptFacts{LogMessage: "node.failed.code: the SQL gives varchar(50), the contract allows varchar(10)",
		Warnings: []string{"node.failed.total: the SQL gives a number with no size"}})
	require.NoError(t, failed.RecordOutcome("failed", "s3://logs/failed", "run-results/failed.json", "", failed.DeployedAt().Add(3*time.Second)))
	passed := validationNode(t, "rel", "node.passed", model.StatusRunning)
	require.NoError(t, passed.RecordOutcome("ok", "s3://logs/passed", "", "", passed.DeployedAt().Add(time.Second)))
	repo := newChainDepRepo(&callLog{}, warned, failed, passed, validationNode(t, "rel", "node.below", model.StatusBlocked, "node.failed"))
	outboxRepo := &captureOutbox{}

	for _, d := range []*model.Deployment{warned, failed, passed} {
		require.NoError(t, validation.SettleNodeTerminal(context.Background(), repo, outboxRepo, &orderedAggRepo{won: true, log: &callLog{}},
			validation.DedupNamespace, legCheck("rel"), d.NodeID(), d.Outcome(), time.Now()))
	}

	own, complete := map[string]any{}, map[string]any{}
	for _, e := range outboxRepo.all {
		var p map[string]any
		require.NoError(t, json.Unmarshal(legResultBody(t, e), &p))
		if p["kind"] == "complete" {
			complete = p
			continue
		}
		for _, k := range []string{"kind", "stage", "release_id"} {
			require.Contains(t, p, k)
			delete(p, k)
		}
		own[p["node_id"].(string)] = p
	}
	require.Len(t, own, 4)
	assert.Equal(t, map[string]any{"node_id": "node.below", "status": "skipped"}, own["node.below"])
	assert.Equal(t, []any{own["node.below"], own["node.failed"], own["node.passed"], own["node.warned"]}, complete["per_node"])
}
