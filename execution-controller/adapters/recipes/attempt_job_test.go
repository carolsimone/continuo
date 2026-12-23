package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func attemptSpec(nodeType pkg_model.NodeType, image string) deploy.JobSpec {
	return deploy.JobSpec{
		TenantID: "default",
		JobName:  "service-1-e2e-schema-ftable-e-7f3e1a2b-r1", TaskID: "3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a",
		RunID: "7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b", ScheduleName: "e2e-schedule-failure",
		ProjectName: "service-1", SchemaName: "e2e_schema", TableName: "ftable_e",
		NodeType: string(nodeType), ImageTag: image, Attempt: 1, TimeoutSeconds: 3600,
	}
}

// A task's Job names its attempt in its labels, its container reads it as
// TASK_ATTEMPT, and the Job ends once the start timeout plus the task's
// timeout has passed since its creation.
func TestTaskRecipe_TheJobCarriesItsAttemptAndItsDeadline(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	for nodeType, image := range map[pkg_model.NodeType]string{
		pkg_model.NodeTypeDbtModel:   "v42",
		pkg_model.NodeTypePythonNode: "ghcr.io/acme/py:12-abc1234",
	} {
		t.Run(string(nodeType), func(t *testing.T) {
			plan, err := testBuilder().TaskRecipe(attemptSpec(nodeType, image))
			require.NoError(t, err)

			job := plan.Recipe.Job
			assert.Equal(t, "1", job.Labels["attempt"])
			assert.True(t, isLabelValue(job.Labels["attempt"]))
			assert.Equal(t, "1", envOf(plan.Recipe.Main(), "TASK_ATTEMPT"))
			assert.Equal(t, uint32(15*60), job.StartTimeoutSeconds)
			assert.Equal(t, uint32(15*60+3600), job.DeadlineSeconds)
			assert.True(t, job.StopOnStartError)
		})
	}
}

// A task's Job carries the id of the run the attempt belongs to under the
// run-id label, the label the worker stops a run's Jobs by.
func TestTaskRecipe_LabelsTheJobWithItsRunID(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	plan, err := testBuilder().TaskRecipe(attemptSpec(pkg_model.NodeTypeDbtModel, "v1"))
	require.NoError(t, err)
	assert.Equal(t, "run-id", recipe.RunLabel)
	assert.Equal(t, "7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b", plan.Recipe.Job.Labels[recipe.RunLabel])
	assert.Equal(t, "3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a", plan.Recipe.Job.Labels["task-id"])
}

// A production task's Job carries no "mode" label: only the release check
// legs (validation, seed build, compile, table check) name their leg on the Job.
func TestTaskRecipe_AProductionJobHasNoModeLabel(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	plan, err := testBuilder().TaskRecipe(attemptSpec(pkg_model.NodeTypeDbtModel, "v1"))
	require.NoError(t, err)
	assert.NotContains(t, plan.Recipe.Job.Labels, "mode")
	assertLabelsAreKubernetesLabels(t, plan.Recipe.Job.Labels, "dbt task")
}

// A dispatch without a timeout cannot run: no deadline could be set.
func TestTaskRecipe_RefusesADispatchWithoutATimeout(t *testing.T) {
	spec := attemptSpec(pkg_model.NodeTypeDbtModel, "v42")
	spec.TimeoutSeconds = 0

	_, err := testBuilder().TaskRecipe(spec)

	require.ErrorIs(t, err, deploy.ErrMalformedDispatch)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// A dispatch of a node type the vocabulary does not declare cannot run.
func TestTaskRecipe_AnUndeclaredNodeTypeIsInvalid(t *testing.T) {
	_, err := testBuilder().TaskRecipe(attemptSpec("dbt-macro", "v42"))

	require.ErrorIs(t, err, deploy.ErrInvalidNodeType)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.ErrorContains(t, err, `unknown node_type "dbt-macro"`, "the message names the type once, in the parse error")
	assert.NotContains(t, err.Error(), `run "dbt-macro"`, "the name is not left dangling after the sentinel text")
}

// A dispatch of an unknown-external node cannot run either: nothing builds
// the table, so no command exists for it and the refusal can never succeed.
func TestTaskRecipe_AnUnknownExternalNodeIsInvalid(t *testing.T) {
	_, err := testBuilder().TaskRecipe(attemptSpec(pkg_model.NodeTypeUnknownExternal, "v42"))

	require.ErrorIs(t, err, deploy.ErrInvalidNodeType)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// seedJobParams are the Job params of a load of the seed
// analytics.seed_fx_rates_eur.
func seedJobParams() taskParams {
	return taskParams{
		JobName: "finance-analytics-seed-fx-rates-eur-5b2e8f10", TaskID: "a1c3e5f7-2b4d-4f60-8a1c-3e5f7b9d1a2c",
		RunID: "5b2e8f10-3a4c-4d7e-9b61-0f8a2c4e6d13", ScheduleName: "seed", ProjectName: "finance",
		SchemaName: "analytics", TableName: "seed_fx_rates_eur",
		NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "v42", Operation: pkg_model.OperationRun,
	}
}

// seedLoadParams is the Job of a production load of the fx seed whose
// dependents check runs in mode.
func seedLoadParams(mode seedreload.DependentsCheckMode) taskParams {
	p := seedJobParams()
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: mode, Family: warehouse.SchemaBound,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current"}}
	return p
}

func setDependentsCheckEnv(t *testing.T) {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.22.0")
	t.Setenv("S3_BUCKET", "continuo")
}

// lastInitContainer builds the pod of seedJobParams with pf as its dependents
// check and returns its last init container.
func lastInitContainer(t *testing.T, pf seedreload.DependentsCheck) recipe.Container {
	t.Helper()
	setDependentsCheckEnv(t)
	p := seedJobParams()
	p.DependentsCheck = &pf
	r, err := dbtTaskRecipe(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	inits := initsOf(r)
	require.NotEmpty(t, inits)
	return inits[len(inits)-1]
}

func TestDbtTaskPod_ASeedWithADependentsCheckRunsItLastBeforeDbt(t *testing.T) {
	setDependentsCheckEnv(t)
	p := seedJobParams() // dbt-seed, SchemaName "analytics", TableName "seed_fx_rates_eur"
	p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur",
		Allowed: []string{"analytics.fx_rates_current", "analytics.fx_rates_latest_eur"}, Acknowledged: []string{}}
	r, err := dbtTaskRecipe(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	inits := initsOf(r)
	last := inits[len(inits)-1]
	assert.Equal(t, "dependents-check", last.Name)
	assert.Subset(t, last.Env, []recipe.EnvVar{
		{Name: "VALIDATION_OP", Value: "dependents_check"}, {Name: "DEPENDENTS_CHECK_MODE", Value: "check"},
		{Name: "DEPENDENTS_CHECK_ENGINE_FAMILY", Value: "schema_bound"},
		{Name: "PROD_SCHEMA", Value: "analytics"}, {Name: "TABLE_NAME", Value: "seed_fx_rates_eur"},
		{Name: "DEPENDENTS_CHECK_ALLOWED", Value: `["analytics.fx_rates_current","analytics.fx_rates_latest_eur"]`},
		{Name: "DEPENDENTS_CHECK_ACKNOWLEDGED", Value: `[]`},
		{Name: "NODE_ID", Value: "analytics.seed_fx_rates_eur"},
	})
	for _, e := range last.Env {
		assert.NotEqual(t, "DBT_TARGET_SCHEMA", e.Name, "R0's dependents_check reads PROD_SCHEMA, never DBT_TARGET_SCHEMA")
	}
	assert.Equal(t, []recipe.Role{ownLogin}, last.Roles, "the check reads production with the project's own login")
	assert.Equal(t, "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.22.0", last.Image)
	assert.Equal(t, recipe.ProfileNonroot, last.Profile)
	// The runner's exit code is the container's: a stop (1) or a bad input
	// (2) fails the init container, so dbt never starts and nothing is dropped.
	assert.Equal(t, maskedCommand("continuo-runtime", "validation-op"), last.Command)
	assert.Equal(t, "dbt-job", r.Main().Name)
	assert.Equal(t, maskedCommand("dbt", "seed", "--select", "seed_fx_rates_eur"), r.Main().Command)
}

// A report-mode dependents check runs the runner as its one plain command,
// under mask: the runner (continuo-python-runtime 0.17.0 and later) exits 0 in
// report mode by itself, so only a failure below its own code (a crash before
// it starts, an out-of-memory kill) fails the container.
func TestDbtTaskPod_AReportDependentsCheckRunsTheRunnerAsAPlainCommand(t *testing.T) {
	last := lastInitContainer(t, seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.LateBinding, Relation: "analytics.seed_fx_rates_eur"}) // Allowed and Acknowledged nil
	assert.Equal(t, maskedCommand("continuo-runtime", "validation-op"), last.Command)
	assert.Subset(t, last.Env, []recipe.EnvVar{{Name: "DEPENDENTS_CHECK_MODE", Value: "report"},
		{Name: "DEPENDENTS_CHECK_ENGINE_FAMILY", Value: "late_binding"},
		{Name: "DEPENDENTS_CHECK_ALLOWED", Value: "[]"}, {Name: "DEPENDENTS_CHECK_ACKNOWLEDGED", Value: "[]"}})
}

func TestDbtTaskPod_ATaskWithoutADependentsCheckHasNoDependentsCheckContainer(t *testing.T) {
	setDependentsCheckEnv(t)
	r, err := dbtTaskRecipe(seedJobParams(), []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	for _, c := range r.Containers {
		assert.NotEqual(t, model.DependentsCheckContainer, c.Name)
	}
}

// Whether or not the install keeps parse caches, the pod's init containers
// are the mask-setup step and the dependents check: the worker, not a
// container of the recipe, stages the parse cache.
func TestDbtTaskPod_TheInitContainersAreTheMaskSetupAndTheDependentsCheck(t *testing.T) {
	for _, bucket := range []string{"continuo", ""} {
		setDependentsCheckEnv(t)
		t.Setenv("S3_BUCKET", bucket)
		p := seedJobParams()
		p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur"}
		r, err := dbtTaskRecipe(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
		require.NoError(t, err)
		assert.Equal(t, []string{recipe.MaskSetupContainer, "dependents-check"}, containerNames(initsOf(r)), "S3_BUCKET=%q", bucket)
	}
}

// A dependents check that cannot run never lets the pod start: a relation without a
// schema and a table, or an install without a validation image, is permanent.
func TestDbtTaskPod_ADependentsCheckThatCannotRunIsPermanent(t *testing.T) {
	for name, c := range map[string]struct {
		relation string
		image    string
	}{
		"a relation of no dot":    {"seed_fx_rates_eur", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.22.0"},
		"a relation of no schema": {".seed", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.22.0"},
		"a relation of no name":   {"analytics.", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.22.0"},
		"no validation image":     {"analytics.seed_fx_rates_eur", ""},
	} {
		t.Run(name, func(t *testing.T) {
			setDependentsCheckEnv(t)
			t.Setenv("VALIDATION_IMAGE", c.image)
			p := seedJobParams()
			p.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: c.relation}
			_, err := dbtTaskPod(p, []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}, "/project/target/partial_parse.msgpack")
			require.ErrorIs(t, err, pkgevents.ErrPermanent)
		})
	}
}

// The dependents check a seed's dispatch carries reaches the recipe, so the
// check runs before the seed's load.
func TestTaskRecipe_ASeedsDependentsCheckReachesItsRecipe(t *testing.T) {
	setDependentsCheckEnv(t)
	spec := attemptSpec(pkg_model.NodeTypeDbtSeed, "v42")
	spec.SchemaName, spec.TableName = "analytics", "seed_fx_rates_eur"
	spec.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur"}

	plan, err := testBuilder().TaskRecipe(spec)
	require.NoError(t, err)

	inits := initsOf(plan.Recipe)
	require.NotEmpty(t, inits)
	assert.Equal(t, "dependents-check", inits[len(inits)-1].Name)
}
