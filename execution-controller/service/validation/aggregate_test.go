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
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// --- fakes -----------------------------------------------------------------

// fakeDepRepo is an in-memory DeploymentRepository for aggregate unit tests.
type fakeDepRepo struct {
	pending int
	results []*model.Deployment
}

func (r *fakeDepRepo) Add(context.Context, *model.Deployment) error { return nil }
func (r *fakeDepRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *fakeDepRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *fakeDepRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *fakeDepRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *fakeDepRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *fakeDepRepo) Save(context.Context, *model.Deployment) error { return nil }

// legCheck is the release check of release under legTenant, the tenant of
// these tests' legs.
func legCheck(release string) model.ReleaseCheckKey {
	return model.ReleaseCheckKey{TenantID: legTenant, ReleaseID: release}
}

func (r *fakeDepRepo) GetByReleaseNode(context.Context, model.ReleaseCheckKey, string, model.Mode) (*model.Deployment, error) {
	return nil, nil
}
func (r *fakeDepRepo) PendingValidationCount(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) (int, error) {
	return r.pending, nil
}
func (r *fakeDepRepo) ListValidationResults(_ context.Context, _ model.ReleaseCheckKey, _ model.Mode) ([]*model.Deployment, error) {
	return r.results, nil
}
func (r *fakeDepRepo) ListValidationByRelease(context.Context, model.ReleaseCheckKey, model.Mode) ([]*model.Deployment, error) {
	return nil, nil
}

var _ repository.DeploymentRepository = (*fakeDepRepo)(nil)

// fakeAggRepo is an in-memory ValidationAggregateRepository for aggregate unit tests.
type fakeAggRepo struct {
	won bool
}

func (r *fakeAggRepo) LockRelease(context.Context, model.ReleaseCheckKey, model.Mode) error {
	return nil
}
func (r *fakeAggRepo) ClaimEmission(context.Context, model.ReleaseCheckKey, model.Mode, time.Time) (bool, error) {
	return r.won, nil
}

var _ repository.ValidationAggregateRepository = (*fakeAggRepo)(nil)

// captureOutbox captures the last outbox entry created, and the full ordered
// sequence of entries so a test can assert on every row a settle produced.
type captureOutbox struct {
	last *outbox.Entry
	all  []*outbox.Entry
}

func (c *captureOutbox) Create(_ context.Context, e *outbox.Entry) error {
	c.last = e
	c.all = append(c.all, e)
	return nil
}
func (c *captureOutbox) GetPendingBatch(context.Context, int) ([]*outbox.Entry, error) {
	return nil, nil
}
func (c *captureOutbox) MarkProcessed(context.Context, uuid.UUID) error        { return nil }
func (c *captureOutbox) MarkProcessedBatch(context.Context, []uuid.UUID) error { return nil }
func (c *captureOutbox) MarkFailed(context.Context, uuid.UUID, string) error   { return nil }
func (c *captureOutbox) IncrementRetry(context.Context, uuid.UUID) error       { return nil }

var _ outbox.Repository = (*captureOutbox)(nil)

// --- tests -----------------------------------------------------------------

func TestEmitValidationAggregate_IncludesCandidateSchema(t *testing.T) {
	// Build a validation Deployment carrying CandidateSchema via command.ValidationDeployTask.
	cmd := command.ValidationDeployTask{
		TenantID:        legTenant,
		ReleaseID:       "rel",
		NodeID:          "n1",
		CandidateSchema: "_candidate_rel",
		JobName:         "j",
		NodeType:        "dbt-model",
		ImageTag:        "t",
	}
	dep := model.NewValidationDeployment(cmd, nil, time.Now(), false)
	// Drive it to a terminal ok outcome so ListValidationResults would include it
	// and Outcome() == "ok".
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	require.NoError(t, dep.RecordOutcome("ok", "", "", "", time.Now()))

	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.EmitValidationAggregateIfComplete(
		context.Background(),
		depRepo,
		outboxRepo,
		aggRepo,
		validation.DedupNamespace,
		model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel"},
		time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last, "expected an outbox entry to be created")
	require.Equal(t, streams.ValidationResultV1, outboxRepo.last.StreamName)
	require.Contains(t, string(outboxRepo.last.Payload), `"kind":"complete"`)
	require.Contains(t, string(outboxRepo.last.Payload), `"candidate_schema":"_candidate_rel"`)
}

// TestEmitValidationAggregate_CarriesDecisionOnly asserts the terminal
// validation.result:v1 (kind=complete) payload carries only the decision
// (aggregate_status) and candidate_schema — never per-node content. Per-node
// results (including dbt_log_uri / run_results_uri) reach release-controller
// through the same stream's separate kind=node projection rows, so re-carrying
// them here would be redundant.
func TestEmitValidationAggregate_CarriesDecisionOnly(t *testing.T) {
	cmd := command.ValidationDeployTask{
		TenantID:        legTenant,
		ReleaseID:       "rel",
		NodeID:          "n1",
		CandidateSchema: "_candidate_rel",
		JobName:         "j",
		NodeType:        "dbt-model",
		ImageTag:        "t",
	}
	dep := model.NewValidationDeployment(cmd, nil, time.Now(), false)
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	require.NoError(t, dep.RecordOutcome("failed", "s3://logs/n1", "run-results/n1.json", "", time.Now()))

	depRepo := &fakeDepRepo{pending: 0, results: []*model.Deployment{dep}}
	outboxRepo := &captureOutbox{}
	aggRepo := &fakeAggRepo{won: true}

	err := validation.EmitValidationAggregateIfComplete(
		context.Background(),
		depRepo,
		outboxRepo,
		aggRepo,
		validation.DedupNamespace,
		model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel"},
		time.Now(),
	)
	require.NoError(t, err)
	require.NotNil(t, outboxRepo.last, "expected an outbox entry to be created")
	require.Equal(t, streams.ValidationResultV1, outboxRepo.last.StreamName)
	payload := string(outboxRepo.last.Payload)
	require.Contains(t, payload, `"kind":"complete"`, "terminal row is distinguished from per-node rows on the shared stream")
	require.Contains(t, payload, `"aggregate_status":"failed"`, "terminal event carries the decision")
	require.Contains(t, payload, `"candidate_schema":"_candidate_rel"`)
	require.NotContains(t, payload, "per_node_results", "terminal event must not re-carry per-node content")
	require.NotContains(t, payload, "run_results_uri", "per-node URIs travel on the projection stream, not the terminal event")
}

func (*fakeDepRepo) AddAttempt(context.Context, *model.Deployment) (bool, error) {
	panic("AddAttempt not used by these tests")
}
func (*fakeDepRepo) LoadByTaskAttempt(context.Context, string, int) (*model.Deployment, bool, error) {
	panic("LoadByTaskAttempt not used by these tests")
}
func (*fakeDepRepo) HasAttemptAfter(context.Context, string, int) (bool, error) {
	panic("HasAttemptAfter not used by these tests")
}

func (r *fakeDepRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *fakeDepRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *fakeDepRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *fakeDepRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *fakeDepRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *fakeDepRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}

// refusedNode is a validation node of release rel that the worker refused
// before its Job ran, with the worker's sentence.
func refusedNode(t *testing.T, nodeID, sentence string) *model.Deployment {
	t.Helper()
	return failedNode(t, nodeID, pkgmodel.FailureReasonRecipeRefused, sentence)
}

// failedNode is a validation node of release rel that failed for reason, with
// the worker's sentence.
func failedNode(t *testing.T, nodeID string, reason pkgmodel.FailureReason, sentence string) *model.Deployment {
	t.Helper()
	dep := model.NewValidationDeployment(command.ValidationDeployTask{TenantID: legTenant, ReleaseID: "rel", NodeID: nodeID,
		CandidateSchema: "_candidate_rel", JobName: "j-" + nodeID, NodeType: "dbt-model", ImageTag: "t"}, nil, time.Now(), false)
	require.NoError(t, dep.Reserve())
	require.NoError(t, handToWorker(dep, time.Now()))
	dep.Observe(model.AttemptFacts{Reason: reason, Message: sentence})
	require.NoError(t, dep.RecordOutcome("failed", "", "", "", time.Now()))
	return dep
}

// A leg one of whose nodes the worker refused says so (recipe_refused) and
// carries one worker's sentence, the refused node's with the lowest id,
// whatever order the nodes are listed in.
func TestEmitValidationAggregate_ARefusedNodeGivesTheSameSentenceInAnyOrder(t *testing.T) {
	a := refusedNode(t, "model.a", "refused (unknown_secret_role): container validate names the role warehouse_verify (a)")
	b := refusedNode(t, "model.b", "refused (unknown_secret_role): container validate names the role warehouse_verify (b)")
	for _, results := range [][]*model.Deployment{{a, b}, {b, a}} {
		outboxRepo := &captureOutbox{}
		require.NoError(t, validation.EmitValidationAggregateIfComplete(context.Background(), &fakeDepRepo{results: results},
			outboxRepo, &fakeAggRepo{won: true}, validation.DedupNamespace, legCheck("rel"), time.Now()))
		require.NotNil(t, outboxRepo.last)
		var entry struct {
			Payload map[string]any `json:"payload"`
		}
		require.NoError(t, json.Unmarshal(outboxRepo.last.Payload, &entry))
		payload := entry.Payload
		require.Equal(t, true, payload["recipe_refused"])
		require.Equal(t, "refused (unknown_secret_role): container validate names the role warehouse_verify (a)", payload["error_detail"])
	}
}

// A leg whose node the worker refused with no sentence of its own still says
// recipe_refused, so release-controller rejects it as a refusal.
func TestEmitValidationAggregate_ARefusedNodeWithNoSentenceStillSaysRecipeRefused(t *testing.T) {
	outboxRepo := &captureOutbox{}
	require.NoError(t, validation.EmitValidationAggregateIfComplete(context.Background(),
		&fakeDepRepo{results: []*model.Deployment{refusedNode(t, "model.a", "")}}, outboxRepo, &fakeAggRepo{won: true},
		validation.DedupNamespace, legCheck("rel"), time.Now()))
	require.NotNil(t, outboxRepo.last)
	var entry struct {
		Payload map[string]any `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(outboxRepo.last.Payload, &entry))
	require.Equal(t, true, entry.Payload["recipe_refused"])
}

// resultOf is the payload of the result of a validation leg whose nodes settled
// as results.
func resultOf(t *testing.T, results ...*model.Deployment) map[string]any {
	t.Helper()
	outboxRepo := &captureOutbox{}
	require.NoError(t, validation.EmitValidationAggregateIfComplete(context.Background(), &fakeDepRepo{results: results},
		outboxRepo, &fakeAggRepo{won: true}, validation.DedupNamespace, legCheck("rel"), time.Now()))
	require.NotNil(t, outboxRepo.last)
	var entry struct {
		Payload map[string]any `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(outboxRepo.last.Payload, &entry))
	return entry.Payload
}

// A leg one of whose nodes was killed at its memory limit says so
// (job_out_of_memory) and carries the worker's sentence, which names the limit
// and the setting, of the killed node with the lowest id, in any order, and
// beside a node that failed on its own code. A node the worker refused comes
// first: its rule keeps every later try out too.
func TestEmitValidationAggregate_ANodeKilledForMemoryGivesItsSentence(t *testing.T) {
	const sentence = "the validation Job of project sales was killed at its memory limit of 1Gi; an admin can raise it (worker.projectJobSizes)"
	a := failedNode(t, "model.a", pkgmodel.FailureReasonExitCode, "exited with code 1")
	b := failedNode(t, "model.b", pkgmodel.FailureReasonOOMKilled, sentence)
	c := failedNode(t, "model.c", pkgmodel.FailureReasonOOMKilled, "the validation Job of project core was killed")
	for _, results := range [][]*model.Deployment{{a, b, c}, {c, b, a}} {
		payload := resultOf(t, results...)
		require.Equal(t, true, payload["job_out_of_memory"])
		require.Equal(t, sentence, payload["error_detail"])
		require.NotContains(t, payload, "recipe_refused")
	}

	payload := resultOf(t, b, refusedNode(t, "model.z", "refused (unknown_secret_role)"))
	require.Equal(t, true, payload["recipe_refused"])
	require.Equal(t, "refused (unknown_secret_role)", payload["error_detail"])
	require.NotContains(t, payload, "job_out_of_memory")

	require.NotContains(t, resultOf(t, a), "job_out_of_memory")
}

// A leg one of whose nodes failed because one of continuo's own steps was killed at
// its memory limit says so the same way, with the sentence that names the step.
func TestEmitValidationAggregate_AStepKilledForMemoryGivesItsSentence(t *testing.T) {
	const sentence = "the stage-in step of the validation Job of project sales was killed at its memory limit of 256Mi, which is fixed"
	payload := resultOf(t, failedNode(t, "model.a", pkgmodel.FailureReasonStepOOMKilled, sentence))
	require.Equal(t, true, payload["job_out_of_memory"])
	require.Equal(t, sentence, payload["error_detail"])

	b := failedNode(t, "model.b", pkgmodel.FailureReasonOOMKilled, "the validation Job of project sales was killed")
	payload = resultOf(t, b, failedNode(t, "model.a", pkgmodel.FailureReasonStepOOMKilled, sentence))
	require.Equal(t, sentence, payload["error_detail"], "the node with the lowest id tells, whichever container was killed")
}
