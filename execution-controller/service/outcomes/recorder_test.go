package outcomes_test

import (
	"context"
	"database/sql"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/outcomes"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/execution-controller/test/fakes"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventsOf returns, for each entry in order, the stream it is written for and
// its event type, separated by a space.
func eventsOf(entries []*outbox.Entry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.StreamName+" "+e.EventType)
	}
	return out
}

// discardLogger is a logger that discards all output, for tests that only
// care about the recorder's return value and side effects.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// The stubs below are small in-memory repositories scoped to this package's
// tests. outcomes is a separate package from service/handlers, so it keeps its
// own copies rather than sharing test-only types across package boundaries.

// stubDeploymentsRepo is a configurable in-memory DeploymentRepository. It
// returns byKey[releaseID|nodeID|mode] from GetByReleaseNode (or sql.ErrNoRows
// when absent), and records every Save call.
type stubDeploymentsRepo struct {
	byKey map[string]*model.Deployment
	saved []*model.Deployment
}

func depKey(releaseID, nodeID string, mode model.Mode) string {
	return releaseID + "|" + nodeID + "|" + string(mode)
}

func (r *stubDeploymentsRepo) Add(context.Context, *model.Deployment) error { return nil }
func (r *stubDeploymentsRepo) LockOpenOfRun(context.Context, string) ([]*model.Deployment, error) {
	return nil, nil
}
func (r *stubDeploymentsRepo) LoadForWorker(context.Context, uuid.UUID) (*model.Deployment, error) {
	return nil, sql.ErrNoRows
}

func (r *stubDeploymentsRepo) LockStopsOfOfflineWorkers(context.Context) ([]model.OfflineStop, time.Time, error) {
	return nil, time.Time{}, nil
}
func (r *stubDeploymentsRepo) LockUnansweredRun(context.Context, []uuid.UUID) (model.UnansweredRun, time.Time, bool, error) {
	return model.UnansweredRun{}, time.Time{}, false, nil
}

func (r *stubDeploymentsRepo) LockAcceptedOnWorker(context.Context, string, string) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *stubDeploymentsRepo) Save(_ context.Context, d *model.Deployment) error {
	r.saved = append(r.saved, d)
	return nil
}
func (r *stubDeploymentsRepo) GetByReleaseNode(_ context.Context, check model.ReleaseCheckKey, nodeID string, mode model.Mode) (*model.Deployment, error) {
	d, ok := r.byKey[depKey(check.ReleaseID, nodeID, mode)]
	if !ok {
		return nil, sql.ErrNoRows
	}
	return d, nil
}
func (r *stubDeploymentsRepo) PendingValidationCount(context.Context, model.ReleaseCheckKey, model.Mode) (int, error) {
	return 0, nil
}
func (r *stubDeploymentsRepo) ListValidationResults(_ context.Context, check model.ReleaseCheckKey, mode model.Mode) ([]*model.Deployment, error) {
	var out []*model.Deployment
	for _, d := range r.byKey {
		if d.ReleaseCheck() == check && d.Mode() == mode {
			out = append(out, d)
		}
	}
	return out, nil
}
func (r *stubDeploymentsRepo) ListValidationByRelease(context.Context, model.ReleaseCheckKey, model.Mode) ([]*model.Deployment, error) {
	return nil, nil
}

// stubAggRepo always wins the emission claim so the settle gate fires: the
// leg's completion event is written only when the claim is won.
type stubAggRepo struct{}

func (*stubAggRepo) LockRelease(context.Context, model.ReleaseCheckKey, model.Mode) error { return nil }
func (*stubAggRepo) ClaimEmission(context.Context, model.ReleaseCheckKey, model.Mode, time.Time) (bool, error) {
	return true, nil
}

// newBlockedValidationDeployment builds a validation deployment in
// status=starting (ready to receive an outcome) for (releaseID, nodeID). Despite
// the name, it is the "ready" fixture the recorder needs — NewValidationDeployment
// with no upstreams starts pending, and RecordOutcome requires a started Job, so
// it is reserved and handed to the worker (handToWorker) before being handed
// to the recorder.
func newBlockedValidationDeployment(t *testing.T, releaseID, nodeID string) *model.Deployment {
	t.Helper()
	cmd := command.ValidationDeployTask{
		TenantID:  "acme",
		ReleaseID: releaseID, NodeID: nodeID, ProjectName: "dbt",
		SchemaName: "public", TableName: "tbl", NodeType: "dbt-model",
		ImageTag: "sha-test", JobName: "validate-" + nodeID,
	}
	now := time.Now()
	d := model.NewValidationDeployment(cmd, nil, now, false)
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, now))
	return d
}

func TestRecord_ValidationOutcomeIsSavedAndSettled(t *testing.T) {
	dep := newBlockedValidationDeployment(t, "rel-1", "svc.tbl")
	repo := &stubDeploymentsRepo{byKey: map[string]*model.Deployment{depKey("rel-1", "svc.tbl", model.ModeValidation): dep}}
	entries := &fakes.FakeOutboxRepository{}
	u := &fakes.FakeUnitOfWork{Deployments: repo, Outbox: entries, ValidationAggregate: &stubAggRepo{}}

	err := outcomes.NewRecorder(discardLogger()).Record(context.Background(), u, outcomes.NodeOutcome{
		Mode: model.ModeValidation, Check: model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"}, NodeID: "svc.tbl", Outcome: "ok", DBTLogURI: "logs/x.log",
	})
	require.NoError(t, err)
	require.NotNil(t, dep.OutcomeAt())
	require.Equal(t, "ok", dep.Outcome())
	// rel-1 has exactly this one node, and stubDeploymentsRepo reports zero
	// pending, so the settle writes both the per-node validation.result row and
	// (this being the release's last node) the terminal aggregate row — two
	// entries, both in the same unit of work as the outcome.
	require.Equal(t, []string{
		streams.ValidationResultV1 + " " + validation.EventTypeValidationNodeResult,
		streams.ValidationResultV1 + " " + validation.EventTypeValidationCompleted,
	}, eventsOf(entries.Entries()),
		"per-node validation.result row and the terminal aggregate must be written in the same unit of work")
}

func TestRecord_SecondCallIsIdempotent(t *testing.T) {
	dep := newBlockedValidationDeployment(t, "rel-1", "svc.tbl")
	require.NoError(t, dep.RecordOutcome("ok", "", "", "", time.Now()))
	repo := &stubDeploymentsRepo{byKey: map[string]*model.Deployment{depKey("rel-1", "svc.tbl", model.ModeValidation): dep}}
	entries := &fakes.FakeOutboxRepository{}
	u := &fakes.FakeUnitOfWork{Deployments: repo, Outbox: entries, ValidationAggregate: &stubAggRepo{}}
	require.NoError(t, outcomes.NewRecorder(discardLogger()).Record(context.Background(), u, outcomes.NodeOutcome{
		Mode: model.ModeValidation, Check: model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"}, NodeID: "svc.tbl", Outcome: "failed",
	}))
	assert.Empty(t, entries.Entries(), "redelivery must not re-settle")
	assert.Empty(t, repo.saved, "redelivery must not re-Save")
}

func TestRecord_UnknownReleaseNodeIsNoOp(t *testing.T) {
	repo := &stubDeploymentsRepo{byKey: map[string]*model.Deployment{}}
	entries := &fakes.FakeOutboxRepository{}
	u := &fakes.FakeUnitOfWork{Deployments: repo, Outbox: entries, ValidationAggregate: &stubAggRepo{}}

	err := outcomes.NewRecorder(discardLogger()).Record(context.Background(), u, outcomes.NodeOutcome{
		Mode: model.ModeValidation, Check: model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-unknown"}, NodeID: "svc.tbl", Outcome: "ok",
	})
	require.NoError(t, err, "an unknown (release,node) row is logged and ignored, not errored")
	assert.Empty(t, repo.saved)
	assert.Empty(t, entries.Entries())
}

// newDeployedSeedBuild builds a seed-build deployment in status=starting, ready
// to receive an outcome, for (releaseID, nodeID).
func newDeployedSeedBuild(t *testing.T, releaseID, nodeID string) *model.Deployment {
	t.Helper()
	cmd := command.ValidationDeployTask{
		TenantID:  "acme",
		ReleaseID: releaseID, NodeID: nodeID, ProjectName: "dbt",
		SchemaName: "public", TableName: nodeID, NodeType: "dbt-seed",
		ImageTag: "sha-seed", JobName: "seed-" + nodeID,
	}
	now := time.Now()
	d := model.NewSeedBuildDeployment(cmd, nil, now)
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, now))
	return d
}

func TestRecord_SeedBuildOutcomeSettlesAggregateWhenComplete(t *testing.T) {
	dep := newDeployedSeedBuild(t, "rel-1", "seed.shop.fx")
	repo := &stubDeploymentsRepo{byKey: map[string]*model.Deployment{depKey("rel-1", "seed.shop.fx", model.ModeSeedBuild): dep}}
	agg := &stubAggRepo{}
	entries := &fakes.FakeOutboxRepository{}
	u := &fakes.FakeUnitOfWork{Deployments: repo, Outbox: entries, ValidationAggregate: agg}

	err := outcomes.NewRecorder(discardLogger()).Record(context.Background(), u, outcomes.NodeOutcome{
		Mode: model.ModeSeedBuild, Check: model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"}, NodeID: "seed.shop.fx", Outcome: "ok", DBTLogURI: "s3://logs/fx",
	})
	require.NoError(t, err)
	require.Len(t, repo.saved, 1)
	assert.Equal(t, "ok", repo.saved[0].Outcome())
	assert.Equal(t, []string{streams.SeedBuildCompletedV1 + " " + validation.EventTypeSeedBuildCompleted}, eventsOf(entries.Entries()),
		"the seed-build aggregate gate ran once the seed is terminal and wrote seed.build.completed:v1 once")
}

// newDeployedCompile builds a compile deployment in status=starting, ready to
// receive an outcome, for (releaseID, nodeID).
func newDeployedCompile(t *testing.T, releaseID, nodeID string) *model.Deployment {
	t.Helper()
	cmd := command.ValidationDeployTask{
		TenantID:  "acme",
		ReleaseID: releaseID, NodeID: nodeID, ProjectName: "dbt",
		SchemaName: "public", TableName: nodeID, NodeType: "dbt-model",
		ImageTag: "sha-compile", JobName: "compile-" + nodeID,
	}
	now := time.Now()
	d := model.NewCompileDeployment(cmd, nil, now)
	require.NoError(t, d.Reserve())
	require.NoError(t, handToWorker(d, now))
	return d
}

func TestRecord_CompileOutcomeCarriesFailedContainer(t *testing.T) {
	dep := newDeployedCompile(t, "rel-1", "model.shop.fx")
	repo := &stubDeploymentsRepo{byKey: map[string]*model.Deployment{depKey("rel-1", "model.shop.fx", model.ModeCompile): dep}}
	agg := &stubAggRepo{}
	entries := &fakes.FakeOutboxRepository{}
	u := &fakes.FakeUnitOfWork{Deployments: repo, Outbox: entries, ValidationAggregate: agg}

	err := outcomes.NewRecorder(discardLogger()).Record(context.Background(), u, outcomes.NodeOutcome{
		Mode: model.ModeCompile, Check: model.ReleaseCheckKey{TenantID: "acme", ReleaseID: "rel-1"}, NodeID: "model.shop.fx",
		Outcome: "failed", DBTLogURI: "s3://logs/fx", FailedContainer: "parse-prod",
	})
	require.NoError(t, err)
	require.Len(t, repo.saved, 1)
	assert.Equal(t, "parse-prod", repo.saved[0].FailedContainer())
	written := entries.Entries()
	require.Len(t, written, 1)
	assert.Equal(t, streams.CompileCompletedV1, written[0].StreamName)
	assert.Contains(t, string(written[0].Payload), `"failed_container":"parse-prod"`)
}

func (*stubDeploymentsRepo) AddAttempt(context.Context, *model.Deployment) (bool, error) {
	panic("AddAttempt not used by these tests")
}
func (*stubDeploymentsRepo) LoadByTaskAttempt(context.Context, string, int) (*model.Deployment, bool, error) {
	panic("LoadByTaskAttempt not used by these tests")
}
func (*stubDeploymentsRepo) HasAttemptAfter(context.Context, string, int) (bool, error) {
	panic("HasAttemptAfter not used by these tests")
}

func (r *stubDeploymentsRepo) LockSchemaDrop(context.Context, string, string) (bool, error) {
	return false, nil
}

func (r *stubDeploymentsRepo) LockOfflineTry(context.Context, uuid.UUID) (model.OfflineStop, time.Time, bool, error) {
	return model.OfflineStop{}, time.Time{}, false, nil
}

func (r *stubDeploymentsRepo) CandidateSchemaOwner(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *stubDeploymentsRepo) CompiledProject(context.Context, model.ReleaseCheckKey) (string, bool, error) {
	return "", false, nil
}

func (r *stubDeploymentsRepo) LockOverdueDrops(context.Context, time.Duration) ([]*model.Deployment, error) {
	return nil, nil
}

func (r *stubDeploymentsRepo) LockEarlierAttempt(context.Context, []uuid.UUID) (*model.Deployment, bool, error) {
	return nil, false, nil
}
