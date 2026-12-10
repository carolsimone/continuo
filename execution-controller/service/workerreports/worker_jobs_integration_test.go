//go:build integration

package workerreports_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// jobRecipes writes a recipe of one container that names the try's Job, or
// fails a view probe's with probeErr.
type jobRecipes struct{ probeErr error }

func (r *jobRecipes) WorkerJobRecipe(mode model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	if mode == model.ModeViewProbe && r.probeErr != nil {
		return recipe.Recipe{}, r.probeErr
	}
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: job.JobName, StartTimeoutSeconds: 60, DeadlineSeconds: 360},
		Containers: []recipe.Container{{Name: "schema-op", Image: "runtime@sha256:aa", Profile: recipe.ProfileNonroot}}}, nil
}

// inTx runs fn in one committed transaction.
func (f *fixture) inTx(t *testing.T, fn func(uow.UnitOfWork)) {
	t.Helper()
	u := postgres.NewPostgresUnitOfWork(f.db, logger())
	require.NoError(t, u.Begin(context.Background()))
	fn(u)
	require.NoError(t, u.Commit())
}

// gatedLeg stores the validation leg of a new release, a root node and a node
// that reads it, both held for the candidate schema, and the first try of the
// schema Job that creates it, handed to acme's worker, as a validation
// request does. It returns the release.
func (f *fixture) gatedLeg(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	release := "rel-" + uuid.NewString()[:8]
	f.inTx(t, func(u uow.UnitOfWork) {
		for _, n := range []struct {
			node string
			ups  []string
		}{{"model.shop.orders", nil}, {"model.shop.daily", []string{"model.shop.orders"}}} {
			d := model.NewValidationDeployment(command.ValidationDeployTask{TenantID: acme.TenantID, ReleaseID: release,
				NodeID: n.node, ProjectName: "shop", SchemaName: "public", TableName: n.node, NodeType: "dbt-model", ImageTag: "v1",
				JobName: "validate-" + uuid.NewString()[:8], CandidateSchema: "_candidate_" + release, UpstreamNodeIDs: n.ups},
				nil, time.Now(), len(n.ups) > 0)
			require.NoError(t, d.HoldForSchema())
			require.NoError(t, u.DeploymentsRepo().Add(ctx, d))
		}
		handed, err := f.jobs.CreateSchema(ctx, u, acme.TenantID, release, "_candidate_"+release, model.ModeValidation)
		require.NoError(t, err)
		require.NotNil(t, handed)
	})
	return release
}

// tries reads the tries of release's schema Job of mode, oldest first.
func (f *fixture) tries(t *testing.T, mode model.Mode, release string) []*model.Deployment {
	t.Helper()
	var ids []uuid.UUID
	require.NoError(t, f.db.Select(&ids, `SELECT id FROM deployments WHERE mode = $1 AND release_id = $2
		ORDER BY (job_params->>'try')::int`, string(mode), release))
	out := make([]*model.Deployment, len(ids))
	for i, id := range ids {
		out[i] = f.load(t, id)
	}
	return out
}

// legStatuses reads the status of each row of release's validation leg.
func (f *fixture) legStatuses(t *testing.T, release string) map[string]string {
	t.Helper()
	var rows []struct {
		Node   string `db:"node_id"`
		Status string `db:"status"`
	}
	require.NoError(t, f.db.Select(&rows, `SELECT node_id, status FROM deployments WHERE mode = 'validation' AND release_id = $1`, release))
	out := map[string]string{}
	for _, r := range rows {
		out[r.Node] = r.Status
	}
	return out
}

// legResults reads the payloads of release's validation results, each node's
// and the leg's.
func (f *fixture) legResults(t *testing.T, release string) []map[string]any {
	t.Helper()
	var payloads [][]byte
	require.NoError(t, f.db.Select(&payloads, `SELECT payload FROM execution_outbox WHERE event_type IN ($1, $2) ORDER BY created_at`,
		validation.EventTypeValidationNodeResult, validation.EventTypeValidationCompleted))
	var out []map[string]any
	for _, p := range payloads {
		_, raw, err := outbox.UnwrapTenant(p)
		require.NoError(t, err)
		var m map[string]any
		require.NoError(t, json.Unmarshal(raw, &m))
		if m["release_id"] == release {
			out = append(out, m)
		}
	}
	return out
}

// launch hands a try waiting for its turn to the worker, as the dispatcher
// does once it reserves Job capacity for it.
func (f *fixture) launch(t *testing.T, d *model.Deployment) {
	t.Helper()
	require.NoError(t, d.Reserve())
	f.inTx(t, func(u uow.UnitOfWork) {
		require.NoError(t, u.DeploymentsRepo().Save(context.Background(), d))
		handed, err := f.jobs.Launch(context.Background(), workerjobs.StoreOf(u), d)
		require.NoError(t, err)
		require.NotNil(t, handed)
	})
}

// A created schema opens its leg's gate: a root node queues now, a node with
// upstreams waits for them, and no task's report is written.
func TestExit_ACreatedCandidateSchemaQueuesItsLeg(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	try := f.tries(t, model.ModeSchemaCreate, release)[0]

	require.NoError(t, f.svc.Exit(context.Background(), acme, try.ID(), ended(0, "")))

	assert.Equal(t, map[string]string{"model.shop.orders": "pending", "model.shop.daily": "blocked"}, f.legStatuses(t, release))
	got := f.load(t, try.ID())
	assert.Equal(t, model.StatusDone, got.Status())
	assert.Equal(t, "ok", got.Outcome())
	assert.Empty(t, f.reports(t), "a schema Job is no task: it reports nothing to run-controller")
}

// A failed create is tried again after a wait, its leg still held; the
// third failure fails the leg: every row is skipped with the Job's message,
// and the leg's result says the candidate schema was not created.
func TestExit_ACreateThatFailsEveryTryFailsItsLegWithTheJobsMessage(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	release := f.gatedLeg(t)
	const denied = "permission denied for database warehouse"

	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	before := time.Now()
	require.NoError(t, f.svc.Exit(ctx, acme, first.ID(), ended(1, denied)))
	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 2)
	assert.Equal(t, "failed", tries[0].Outcome())
	second := tries[1]
	assert.Equal(t, model.StatusPending, second.Status(), "the second try waits for its turn")
	assert.WithinDuration(t, before.Add(5*time.Second), second.NextAttemptAt(), 2*time.Second)
	assert.Equal(t, map[string]string{"model.shop.orders": "gated", "model.shop.daily": "gated"}, f.legStatuses(t, release))
	assert.Empty(t, f.legResults(t, release))

	f.launch(t, second)
	require.NoError(t, f.svc.Exit(ctx, acme, second.ID(), ended(1, denied)))
	third := f.tries(t, model.ModeSchemaCreate, release)[2]
	f.launch(t, third)
	require.NoError(t, f.svc.Exit(ctx, acme, third.ID(), ended(1, denied)))

	assert.Len(t, f.tries(t, model.ModeSchemaCreate, release), 3, "three tries are spent")
	assert.Equal(t, map[string]string{"model.shop.orders": "skipped", "model.shop.daily": "skipped"}, f.legStatuses(t, release))
	results := f.legResults(t, release)
	require.Len(t, results, 3, "one result per node, then the leg's")
	for _, node := range results[:2] {
		assert.Equal(t, "node", node["kind"])
		assert.Equal(t, "skipped", node["status"], "a node that never ran is skipped, not failed")
	}
	leg := results[2]
	assert.Equal(t, "complete", leg["kind"])
	assert.Equal(t, "failed", leg["aggregate_status"])
	assert.Equal(t, true, leg["candidate_schema_not_created"])
	assert.Equal(t, denied, leg["error_detail"])
	assert.Empty(t, f.reports(t))
}

// A schema Job's Run the worker never answered counts as a failed try: the
// next try waits its turn, and no task's report is written.
func TestFailUnansweredRuns_AnUnansweredSchemaJobIsTriedAgain(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	f.goOffline(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	_, err := f.db.Exec(`UPDATE deployments SET start_by = now() - interval '45 seconds' WHERE id = $1`, first.ID())
	require.NoError(t, err)
	_, err = f.db.Exec(`UPDATE worker_intents SET start_by = now() - interval '45 seconds' WHERE deployment_id = $1`, first.ID())
	require.NoError(t, err)

	failed, err := f.svc.FailUnansweredRuns(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, failed)

	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 2)
	assert.Equal(t, "failed", tries[0].Outcome())
	require.NotNil(t, tries[0].ErrorMessage())
	assert.Contains(t, *tries[0].ErrorMessage(), "worker offline since ")
	assert.Equal(t, model.StatusPending, tries[1].Status())
	assert.Empty(t, f.reports(t))
}

// A failed drop is tried again a minute later.
func TestExit_AFailedDropIsTriedAgainLater(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	release := f.gatedLeg(t)
	f.inTx(t, func(u uow.UnitOfWork) {
		handed, err := f.jobs.DropSchema(ctx, u, release, "_candidate_"+release)
		require.NoError(t, err)
		require.NotNil(t, handed)
		assert.Equal(t, acme, *handed, "the drop goes to the worker of the tenant whose check used the schema")
		again, err := f.jobs.DropSchema(ctx, u, release, "_candidate_"+release)
		require.NoError(t, err)
		assert.Nil(t, again, "a drop already under way is not written twice")
	})
	first := f.tries(t, model.ModeSchemaDrop, release)
	require.Len(t, first, 1)

	before := time.Now()
	require.NoError(t, f.svc.Exit(ctx, acme, first[0].ID(), ended(1, "could not obtain lock on schema")))

	tries := f.tries(t, model.ModeSchemaDrop, release)
	require.Len(t, tries, 2)
	assert.Equal(t, model.StatusPending, tries[1].Status())
	assert.WithinDuration(t, before.Add(time.Minute), tries[1].NextAttemptAt(), 2*time.Second)
}

// A release check of which this install holds no row that used a candidate
// schema created none here: nothing is dropped.
func TestDropSchema_ACheckThatUsedNoSchemaHereDropsNothing(t *testing.T) {
	f := newFixture(t)
	release := "rel-" + uuid.NewString()[:8]
	f.inTx(t, func(u uow.UnitOfWork) {
		handed, err := f.jobs.DropSchema(context.Background(), u, release, "_candidate_"+release)
		require.NoError(t, err)
		assert.Nil(t, handed)
	})
	assert.Empty(t, f.tries(t, model.ModeSchemaDrop, release))
}
