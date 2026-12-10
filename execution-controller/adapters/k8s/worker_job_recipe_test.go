package k8s

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
)

// goldenWorkerJobs are the tries of the golden schema Job and dependents
// drop recipes, by the name of their golden files.
var goldenWorkerJobs = []struct {
	name string
	mode model.Mode
	job  command.WorkerJob
}{
	{"schema-create", model.ModeSchemaCreate, command.WorkerJob{TenantID: "default", ReleaseID: "rel-669e6eb5",
		CandidateSchema: "_candidate_e2e_rel_669e6eb5", Gates: "validation", Try: 1, JobName: "ensure-schema-candidate-e2e-rel-669e6eb5-0a1b2c3d"}},
	{"schema-drop", model.ModeSchemaDrop, command.WorkerJob{TenantID: "default", ReleaseID: "rel-669e6eb5",
		CandidateSchema: "_candidate_e2e_rel_669e6eb5", Try: 2, JobName: "drop-schema-candidate-e2e-rel-669e6eb5-4e5f6a7b"}},
	{"dependents-drop", model.ModeDependentsDrop, command.WorkerJob{TenantID: "default", DropFor: "6f1c3b0e-0000-4000-8000-000000000009",
		Schema: "analytics", Table: "fx_rates", Objects: []string{"bi.fx_rates_report"}, Try: 1,
		JobName: "drop-dependents-analytics-fx-rates-8c9d0e1f"}},
}

// The recipe of each schema Job and of the dependents drop is its golden recipe,
// which the worker turns into a Job.
func TestTheRecipeOfEachWorkerJobIsItsGoldenRecipe(t *testing.T) {
	for _, c := range goldenWorkerJobs {
		t.Run(c.name, func(t *testing.T) {
			goldenDbtRun(t)
			r, err := goldenDeployer().WorkerJobRecipe(c.mode, c.job)
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// A schema Job runs one plain command of the validation image, the op on the
// candidate schema, with the warehouse Secret and nothing else: no storage
// keys, no SQL, no table. A dependents drop runs the drop op on the objects, under
// the 40 seconds its seed load waits for it.
func TestAWorkerJobRunsItsOpWithTheWarehouseSecretAlone(t *testing.T) {
	create, err := goldenDeployer().WorkerJobRecipe(model.ModeSchemaCreate, goldenWorkerJobs[0].job)
	require.NoError(t, err)
	require.Len(t, create.Containers, 1)
	c := create.Main()
	assert.Equal(t, "schema-job", c.Name)
	assert.Equal(t, []string{"continuo-runtime", "validation-op"}, c.Command)
	assert.Equal(t, []string{"continuo-warehouse-validation"}, c.Secrets)
	assert.ElementsMatch(t, []recipe.EnvVar{{Name: "DBT_TARGET_SCHEMA", Value: "_candidate_e2e_rel_669e6eb5"},
		{Name: "VALIDATION_OP", Value: "ensure_schema"}}, c.Env)
	assert.Equal(t, recipe.ProfileNonroot, c.Profile)

	drop, err := goldenDeployer().WorkerJobRecipe(model.ModeSchemaDrop, goldenWorkerJobs[1].job)
	require.NoError(t, err)
	assert.Contains(t, drop.Main().Env, recipe.EnvVar{Name: "VALIDATION_OP", Value: "drop_schema"})

	deps, err := goldenDeployer().WorkerJobRecipe(model.ModeDependentsDrop, goldenWorkerJobs[2].job)
	require.NoError(t, err)
	assert.Equal(t, "drop-dependents", deps.Main().Name)
	assert.ElementsMatch(t, []recipe.EnvVar{{Name: "VALIDATION_OP", Value: "drop_dependents"},
		{Name: "PROD_SCHEMA", Value: "analytics"}, {Name: "TABLE_NAME", Value: "fx_rates"},
		{Name: "DROP_DEPENDENTS_OBJECTS", Value: `["bi.fx_rates_report"]`}, {Name: "NODE_ID", Value: "analytics.fx_rates"}}, deps.Main().Env)
	assert.Equal(t, map[string]string{"app": "continuo-dependents-drop"}, deps.Job.Labels)
	// answerTime is what the worker needs once the drop's Job ended: read
	// the container's log and send the exit record.
	const answerTime = 10 * time.Second
	assert.LessOrEqual(t, model.DependentsDropStartWithin+time.Duration(deps.Job.DeadlineSeconds)*time.Second+answerTime, model.DependentsDropWait,
		"created by its start-by time on a worker whose clock is right, a drop that runs to its deadline still answers before its seed load stops waiting")
	// deliveryTime is what the Run needs to reach the worker once it is
	// written: the notification, its numbering and the stream.
	const deliveryTime = 5 * time.Second
	assert.GreaterOrEqual(t, model.DependentsDropStartWithin, workerprotocol.ClockOffsetLimit+deliveryTime,
		"a worker whose clock runs fast by as much as it may still finds the drop's Run before its start-by time")
}

// The labels of a worker Job are valid label values, and keep the Job out of
// execution-controller's own Job watch, whatever the worker adds.
func TestAWorkerJobsLabelsAreValidAndInvisibleToTheJobWatch(t *testing.T) {
	sel, err := labels.Parse(JobSelector)
	require.NoError(t, err)
	for _, c := range goldenWorkerJobs {
		r, err := goldenDeployer().WorkerJobRecipe(c.mode, c.job)
		require.NoError(t, err)
		for k, v := range r.Job.Labels {
			assert.Empty(t, validation.IsValidLabelValue(v), "%s: label %s=%q", c.name, k, v)
		}
		assert.False(t, sel.Matches(labels.Set(r.Job.Labels)), c.name)
		assert.Empty(t, validation.IsDNS1123Label(r.Job.Name), "%s: Job name %q", c.name, r.Job.Name)
	}
}

// A schema Job acts only on a schema named _candidate_…, and an install with
// no validation image runs none: both refusals are permanent.
func TestAWorkerJobRefusesAProductionSchemaAndAMissingImage(t *testing.T) {
	prod := goldenWorkerJobs[1].job
	prod.CandidateSchema = "analytics"
	_, err := goldenDeployer().WorkerJobRecipe(model.ModeSchemaDrop, prod)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), `refusing to run drop_schema on non-candidate schema "analytics"`)

	t.Setenv("VALIDATION_IMAGE", "")
	_, err = goldenDeployer().WorkerJobRecipe(model.ModeDependentsDrop, goldenWorkerJobs[2].job)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "VALIDATION_IMAGE not configured")
	_, err = goldenDeployer().WorkerJobRecipe(model.ModeValidation, goldenWorkerJobs[0].job)
	assert.Error(t, err, "a release check leg is no worker Job")
}
