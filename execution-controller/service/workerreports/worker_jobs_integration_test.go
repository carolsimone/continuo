//go:build integration

package workerreports_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/postgres"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	"github.com/carolsimone/continuo/execution-controller/service/workerjobs"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// jobRecipes writes a recipe of one container that names the try's Job, or
// fails a dependents drop's with dropErr and a schema Job's with schemaErr.
type jobRecipes struct{ dropErr, schemaErr error }

func (r *jobRecipes) WorkerJobRecipe(mode model.Mode, job command.WorkerJob) (recipe.Recipe, error) {
	if mode == model.ModeDependentsDrop && r.dropErr != nil {
		return recipe.Recipe{}, r.dropErr
	}
	if mode != model.ModeDependentsDrop && r.schemaErr != nil {
		return recipe.Recipe{}, r.schemaErr
	}
	return recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: job.JobName, StartTimeoutSeconds: 60, DeadlineSeconds: 360},
		Containers: []recipe.Container{{Name: "schema-op", Image: "runtime@sha256:aa", Profile: recipe.ProfileNonroot}}}, nil
}

// inTx runs fn in one committed transaction; a failed assertion in fn rolls
// it back, so the test database's cleanup is not left waiting on its locks.
func (f *fixture) inTx(t *testing.T, fn func(uow.UnitOfWork)) {
	t.Helper()
	u := postgres.NewPostgresUnitOfWork(f.db, logger())
	require.NoError(t, u.Begin(context.Background()))
	committed := false
	defer func() {
		if !committed {
			_ = u.Rollback()
		}
	}()
	fn(u)
	require.NoError(t, u.Commit())
	committed = true
}

// gatedLeg stores the validation leg of a new release, a root node and a node
// that reads it, both held for the candidate schema, and the first try of the
// schema Job that creates it, as a validation request does, then hands that
// try to acme's worker as the dispatcher does once it claims it. It returns
// the release.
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
		require.NoError(t, f.jobs.CreateSchema(ctx, u, model.ReleaseCheckKey{TenantID: acme.TenantID, ReleaseID: release}, "sales", "_candidate_"+release, model.ModeValidation))
	})
	first := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, first, 1)
	require.Equal(t, model.StatusPending, first[0].Status(), "the first try waits for the dispatcher's claim")
	f.launchTry(t, first[0])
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
	require.NotNil(t, f.launchTry(t, d))
}

// launchTry reserves the try d and hands it to its tenant's worker, as the
// dispatcher's claim and launch do, and returns the worker it was handed to,
// nil when the try could not be handed over.
func (f *fixture) launchTry(t *testing.T, d *model.Deployment) *workerconn.Identity {
	t.Helper()
	require.NoError(t, d.Reserve())
	var handed *workerconn.Identity
	f.inTx(t, func(u uow.UnitOfWork) {
		require.NoError(t, u.DeploymentsRepo().Save(context.Background(), d))
		var err error
		handed, err = f.jobs.Launch(context.Background(), workerjobs.StoreOf(u), d)
		require.NoError(t, err)
	})
	return handed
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
	assert.Equal(t, []any{
		map[string]any{"node_id": "model.shop.daily", "status": "skipped"},
		map[string]any{"node_id": "model.shop.orders", "status": "skipped"},
	}, leg["per_node"])
	assert.Empty(t, f.reports(t))
}

// A schema Job's message longer than the limit is stored cut before the
// character the limit falls inside of: Postgres refuses half a character, and
// the worker would send the exit record again for ever.
func TestExit_ALongSchemaJobMessageIsCutBetweenCharactersAndEndsTheTry(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	start := strings.Repeat("x", 1999)

	require.NoError(t, f.svc.Exit(context.Background(), acme, first.ID(), ended(1, start+"→ the rest")))

	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 2, "the failed try is followed by the next one")
	assert.Equal(t, "failed", tries[0].Outcome())
	require.NotNil(t, tries[0].ErrorMessage())
	assert.Equal(t, start+"...[truncated]", *tries[0].ErrorMessage())
}

// A create the worker refused before its Job ran (its project maps no
// warehouse role) is not tried again, since no try can pass a rule of the
// worker's settings: its leg fails at once, every row skipped, and the leg's
// result says the schema was not created because the worker refused the
// recipe, with the worker's sentence.
func TestExit_ACreateTheWorkerRefusedFailsItsLegAtOnceAsARefusal(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	text := "refused (unknown_secret_role): container ensure-schema names the role warehouse, which the worker's " +
		"settings (WORKER_SECRET_ROLES) map to no Secret for the project shop"

	require.NoError(t, f.svc.Exit(context.Background(), acme, first.ID(), model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused,
		Refusal: pkgmodel.WorkerRefusalUnknownSecretRole, PlatformText: text, Digest: "sha256:" + uuid.NewString()}))

	assert.Len(t, f.tries(t, model.ModeSchemaCreate, release), 1, "no try can pass a rule of the worker's settings")
	assert.Equal(t, map[string]string{"model.shop.orders": "skipped", "model.shop.daily": "skipped"}, f.legStatuses(t, release))
	results := f.legResults(t, release)
	require.NotEmpty(t, results)
	leg := results[len(results)-1]
	assert.Equal(t, "complete", leg["kind"])
	assert.Equal(t, true, leg["candidate_schema_not_created"])
	assert.Equal(t, true, leg["recipe_refused"])
	assert.Equal(t, text, leg["error_detail"])
}

// noMachine is the exit record of a try whose Job got no machine within the
// machine timeout.
func noMachine() model.ExitRecord {
	return model.ExitRecord{Ending: pkgmodel.WorkerEndingMachineTimeout,
		PlatformText: "no machine for 60 minutes: 0/3 nodes are available: 3 Insufficient memory.", Digest: "sha256:" + uuid.NewString()}
}

// A create whose Job got no machine within the machine timeout is not tried
// again: its release check waited that long already. Its leg fails at once with
// Kubernetes' reason, which is no refusal of the recipe.
func TestExit_ACreateThatGotNoMachineFailsItsLegAtOnce(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	record := noMachine()

	require.NoError(t, f.svc.Exit(context.Background(), acme, first.ID(), record))

	assert.Len(t, f.tries(t, model.ModeSchemaCreate, release), 1, "a Job that got no machine is not run again")
	assert.Equal(t, map[string]string{"model.shop.orders": "skipped", "model.shop.daily": "skipped"}, f.legStatuses(t, release))
	results := f.legResults(t, release)
	require.NotEmpty(t, results)
	leg := results[len(results)-1]
	assert.Equal(t, "complete", leg["kind"])
	assert.Equal(t, true, leg["candidate_schema_not_created"])
	assert.NotEqual(t, true, leg["recipe_refused"])
	assert.Equal(t, record.PlatformText, leg["error_detail"])
}

// A create whose Job was killed at its memory limit is not tried again, since
// every try has the same limit: its leg fails at once, and the leg's result says
// so with the worker's sentence alone, whatever the container printed; the try
// keeps both. A kill of one of continuo's own steps is the same.
func TestExit_ACreateKilledForMemoryFailsItsLegAtOnce(t *testing.T) {
	for name, ending := range map[string]pkgmodel.WorkerEnding{"the schema Job's container": pkgmodel.WorkerEndingOutOfMemory,
		"one of continuo's own steps": pkgmodel.WorkerEndingStepOutOfMemory} {
		t.Run(name, func(t *testing.T) { testACreateKilledForMemoryFailsItsLegAtOnce(t, ending) })
	}
}

func testACreateKilledForMemoryFailsItsLegAtOnce(t *testing.T, ending pkgmodel.WorkerEnding) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	record := killedForMemory("ensure-schema", "the validation Job of project shop was killed at its memory limit of 1Gi; an admin can raise it (worker.projectJobSizes)", "connecting to the warehouse")
	record.Ending = ending

	require.NoError(t, f.svc.Exit(context.Background(), acme, first.ID(), record))

	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 1, "a Job killed for memory is not run again")
	assert.Equal(t, record.PlatformText+"\nconnecting to the warehouse", *tries[0].ErrorMessage())
	assert.Equal(t, map[string]string{"model.shop.orders": "skipped", "model.shop.daily": "skipped"}, f.legStatuses(t, release))
	results := f.legResults(t, release)
	require.NotEmpty(t, results)
	leg := results[len(results)-1]
	assert.Equal(t, "complete", leg["kind"])
	assert.Equal(t, true, leg["candidate_schema_not_created"])
	assert.Equal(t, true, leg["job_out_of_memory"])
	assert.NotContains(t, leg, "recipe_refused")
	assert.Equal(t, record.PlatformText, leg["error_detail"])
}

// A drop whose Job got no machine within the machine timeout, or was killed at
// its memory limit, is not tried again either.
func TestExit_ADropThatGotNoMachineOrWasKilledForMemoryIsNotTriedAgain(t *testing.T) {
	for name, record := range map[string]model.ExitRecord{"no machine": noMachine(),
		"killed for memory": killedForMemory("drop-schema", "the validation Job of project shop was killed", "")} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			release := f.gatedLeg(t)
			f.inTx(t, func(u uow.UnitOfWork) {
				require.NoError(t, f.jobs.DropSchema(context.Background(), u, model.ReleaseCheckKey{TenantID: acme.TenantID, ReleaseID: release}, "_candidate_"+release))
			})
			drop := f.tries(t, model.ModeSchemaDrop, release)[0]
			f.launch(t, drop)

			require.NoError(t, f.svc.Exit(context.Background(), acme, drop.ID(), record))

			tries := f.tries(t, model.ModeSchemaDrop, release)
			require.Len(t, tries, 1)
			assert.Equal(t, "failed", tries[0].Outcome())
		})
	}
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
		check := model.ReleaseCheckKey{TenantID: acme.TenantID, ReleaseID: release}
		require.NoError(t, f.jobs.DropSchema(ctx, u, check, "_candidate_"+release))
		require.NoError(t, f.jobs.DropSchema(ctx, u, check, "_candidate_"+release))
	})
	first := f.tries(t, model.ModeSchemaDrop, release)
	require.Len(t, first, 1, "a drop already under way is not written twice")
	assert.Equal(t, model.StatusPending, first[0].Status(), "the drop waits for the dispatcher's claim")
	assert.Equal(t, &acme, f.launchTry(t, first[0]), "the drop goes to the worker of the tenant whose check used the schema")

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
		require.NoError(t, f.jobs.DropSchema(context.Background(), u, model.ReleaseCheckKey{TenantID: acme.TenantID, ReleaseID: release},
			"_candidate_"+release))
	})
	assert.Empty(t, f.tries(t, model.ModeSchemaDrop, release))
}

// A schema Job's Run must reach the worker within a minute: a worker that
// does not answer it fails the try 30 seconds after that, not after a task's
// start timeout.
func TestCreateSchema_TheWorkerMustCreateTheJobWithinAMinute(t *testing.T) {
	f := newFixture(t)
	before := time.Now()
	release := f.gatedLeg(t)
	try := f.tries(t, model.ModeSchemaCreate, release)[0]
	require.NotNil(t, try.StartBy())
	assert.WithinDuration(t, before.Add(time.Minute), *try.StartBy(), 5*time.Second)
}

// A schema Job whose recipe can never be written (a schema that is no
// candidate schema, an install with no validation image) is not tried again:
// its leg fails at once with the reason.
func TestCreateSchema_ARecipeThatCanNeverBeWrittenFailsTheLegAtOnce(t *testing.T) {
	f := newFixture(t)
	f.recipes.schemaErr = errors.Join(pkgevents.ErrPermanent, errors.New("VALIDATION_IMAGE not configured"))
	release := f.gatedLeg(t)

	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 1, "no second try")
	assert.Equal(t, "failed", tries[0].Outcome())
	assert.Equal(t, map[string]string{"model.shop.orders": "skipped", "model.shop.daily": "skipped"}, f.legStatuses(t, release))
	results := f.legResults(t, release)
	require.NotEmpty(t, results)
	assert.Equal(t, true, results[len(results)-1]["candidate_schema_not_created"])
}

// A schema Job's try the worker accepted, whose worker then stays offline,
// fails once no pod of it can run any more (its start-by time, its Job's
// deadline and the pods' grace period have passed), and the next try waits
// its turn: the leg never waits on a worker that does not come back.
func TestSettleStopsOfOfflineWorkers_AnAcceptedSchemaJobOfAnOfflineWorkerIsTriedAgain(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]
	// The recipe's deadline is 360 s (jobRecipes); the try was handed over
	// long enough ago that no pod of it can run.
	_, err := f.db.Exec(`UPDATE deployments SET start_by = now() - interval '7 minutes', deployed_at = now() - interval '7 minutes' WHERE id = $1`, first.ID())
	require.NoError(t, err)
	f.goOffline(t)

	settled, err := f.svc.SettleStopsOfOfflineWorkers(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, settled)

	tries := f.tries(t, model.ModeSchemaCreate, release)
	require.Len(t, tries, 2)
	assert.Equal(t, "failed", tries[0].Outcome())
	require.NotNil(t, tries[0].ErrorMessage())
	assert.Contains(t, *tries[0].ErrorMessage(), "worker offline since ")
	assert.Equal(t, model.StatusPending, tries[1].Status())
	assert.Empty(t, f.reports(t))
}

// A schema create the worker refused with no sentence of its own still fails
// its leg as a refusal, with a message that says the schema was not created,
// so the release is never rejected for a reason a code change could fix.
func TestExit_ACreateTheWorkerRefusedWithNoTextStillFailsItsLegAsARefusal(t *testing.T) {
	f := newFixture(t)
	release := f.gatedLeg(t)
	first := f.tries(t, model.ModeSchemaCreate, release)[0]

	require.NoError(t, f.svc.Exit(context.Background(), acme, first.ID(), model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused,
		Refusal: pkgmodel.WorkerRefusalUnknownSecretRole, Digest: "sha256:" + uuid.NewString()}))

	results := f.legResults(t, release)
	require.NotEmpty(t, results)
	leg := results[len(results)-1]
	assert.Equal(t, true, leg["candidate_schema_not_created"])
	assert.Equal(t, true, leg["recipe_refused"])
	assert.Equal(t, "the worker refused the recipe of the schema Job that creates the candidate schema", leg["error_detail"])
}
