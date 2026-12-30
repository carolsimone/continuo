package recipes

import (
	"flag"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files under pkg/recipe/testdata")

// goldenDir holds the golden recipes execution-controller's recipe builder
// writes and the worker's Job builder reads.
const goldenDir = "../../../pkg/recipe/testdata"

// goldenDbtRun is the dispatch of the dbt-run golden files: the second
// attempt of a dbt model's run, its image recorded by digest.
func goldenDbtRun(t *testing.T) deploy.JobSpec {
	t.Setenv("DOCKERHUB_USERNAME", "acme")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41")
	t.Setenv("S3_SIDECAR_IMAGE", "ghcr.io/carolsimone/continuo-s3-sidecar@sha256:5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1")
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07")
	return deploy.JobSpec{
		TenantID: "default",
		JobName:  "prod-sales-analytics-fct-orders-3f9c2a-a2", TaskID: "3f9c2a7e-0000-4000-8000-000000000001",
		RunID: "9a1b4f20-0000-4000-8000-000000000002", ScheduleName: "daily", ProjectName: "sales",
		SchemaName: "analytics", TableName: "fct_orders", NodeType: "dbt-model", ImageTag: "v42",
		ImageDigest: "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
		Operation:   "run", Attempt: 2, TimeoutSeconds: 3600,
	}
}

// goldenSeed is goldenDbtRun turned into the load of the seed analytics.fx_rates.
func goldenSeed(spec deploy.JobSpec) deploy.JobSpec {
	spec.JobName, spec.TableName, spec.NodeType = "prod-sales-analytics-fx-rates-3f9c2a-a2", "fx_rates", "dbt-seed"
	return spec
}

// goldenCases are the dispatches of the golden files, one for each kind of
// dbt task the worker runs, by the name of their golden files.
var goldenCases = []struct {
	name   string
	change func(deploy.JobSpec) deploy.JobSpec
}{
	{"dbt-run", func(s deploy.JobSpec) deploy.JobSpec { return s }},
	{"dbt-test", func(s deploy.JobSpec) deploy.JobSpec { s.Operation = "test"; return s }},
	// A node that asks for memory alone.
	{"dbt-build", func(s deploy.JobSpec) deploy.JobSpec {
		s.Operation, s.Asked = "build", pkgmodel.JobAmounts{MemoryBytes: 8 << 30}
		return s
	}},
	{"dbt-full-refresh", func(s deploy.JobSpec) deploy.JobSpec { s.Operation = "full_refresh"; return s }},
	// A seed load whose dependents check runs in check mode: it stops the
	// load when it finds an object outside the allowed set.
	{"seed-dependents-check", func(s deploy.JobSpec) deploy.JobSpec {
		s = goldenSeed(s)
		s.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_eur"}}
		return s
	}},
	// An operator's full refresh of a seed whose full refresh setting is
	// false: continuo-dbt runs the team's seed command over a copy of the
	// project that holds the full refresh macro, after the dependents check.
	{"seed-full-refresh-override", func(s deploy.JobSpec) deploy.JobSpec {
		s = goldenSeed(s)
		s.OverridesFullRefreshSetting = true
		s.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_eur"}, Acknowledged: []string{"reporting.fx_view"}}
		return s
	}},
	// A seed's full refresh on Trino: continuo-dbt runs the team's seed
	// command with the seed load macro, after a check-mode dependents check on
	// the late-binding family that lets an acknowledged object through.
	{"seed-load-trino", func(s deploy.JobSpec) deploy.JobSpec {
		s = goldenSeed(s)
		s.SeedLoadMacro = true
		s.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.LateBinding,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_eur"}, Acknowledged: []string{"reporting.fx_view"}}
		return s
	}},
}

// goldenPythonRun is the dispatch of the python-node golden files: the first
// attempt of a Python node's run, its image recorded by digest and its
// content hash carried. The Job storage Secret names its keys other than the
// defaults, so a python-csv recipe shows which key each value comes from.
func goldenPythonRun(t *testing.T) deploy.JobSpec {
	spec := goldenDbtRun(t)
	spec.JobName, spec.TaskID = "prod-crm-analytics-churn-score-7d21e0-a1", "7d21e0b4-0000-4000-8000-000000000003"
	spec.ProjectName, spec.TableName, spec.NodeType = "crm", "churn_score", "python-node"
	spec.ImageTag = "registry.acme.com/crm-python:v7"
	spec.ImageDigest = "sha256:9a07c0ffee9a07c0ffee9a07c0ffee9a07c0ffee9a07c0ffee9a07c0ffee9a07"
	spec.ContentHash = "sha256:5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3a"
	spec.Attempt, spec.Operation = 1, "" // a run: the operation vocabulary names it with the empty value
	return spec
}

// pythonGoldenCases are the dispatches of the golden files of the three
// Python kinds the worker runs, by the name of their golden files.
var pythonGoldenCases = []struct {
	name   string
	change func(deploy.JobSpec) deploy.JobSpec
}{
	// A node that asks for both memory and CPU.
	{"python-node", func(s deploy.JobSpec) deploy.JobSpec {
		s.Asked = pkgmodel.JobAmounts{MemoryBytes: 6 << 30, CPUMillicores: 2500}
		return s
	}},
	// A python-csv node reads its CSV itself, with the Job storage keys.
	{"python-csv", func(s deploy.JobSpec) deploy.JobSpec { s.NodeType = "python-csv"; return s }},
	// A python-api node gets its own continuo-api-<name> Secret, and a build
	// dispatches as a run.
	{"python-api", func(s deploy.JobSpec) deploy.JobSpec {
		s.NodeType, s.SecretRef, s.Operation = "python-api", "continuo-api-crm", "build"
		return s
	}},
}

// goldenBuilder is the Builder of the golden recipes: the built-in dbt
// commands, a start timeout of 15 minutes and a leg timeout of 30.
func goldenBuilder() *Builder { return testBuilder() }

// The recipe of each kind of dbt task is its golden recipe, which the worker
// turns into a Job.
func TestTheRecipeOfEachDbtTaskIsItsGoldenRecipe(t *testing.T) {
	for _, c := range goldenCases {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().TaskRecipe(c.change(goldenDbtRun(t)))
			r := plan.Recipe
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// The recipe of a task's attempt says how many attempts before it were killed
// for their memory, whatever the node runs, and names no amount of memory for
// it: the worker works the amount out.
func TestATasksRecipeSaysHowManyAttemptsWereKilledForTheirMemory(t *testing.T) {
	for name, spec := range map[string]deploy.JobSpec{"dbt": goldenDbtRun(t), "python": goldenPythonRun(t)} {
		spec.MemoryKills = 2
		plan, err := goldenBuilder().TaskRecipe(spec)
		require.NoError(t, err, name)
		assert.Equal(t, int32(2), plan.Recipe.Job.MemoryKills, name)
		assert.Zero(t, plan.Recipe.Job.Asked, name)
	}
}

// The recipe of each Python kind is its golden recipe, which the worker turns
// into a Job.
func TestTheRecipeOfEachPythonKindIsItsGoldenRecipe(t *testing.T) {
	for _, c := range pythonGoldenCases {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().TaskRecipe(c.change(goldenPythonRun(t)))
			r := plan.Recipe
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// A Python node's recipe names its command, continuo-runtime run, under mask,
// rather than relying on the image's own start command, and carries the run's values, and
// never a storage key (TestAPythonTasksRolesAreItsAPISecretItsLoginAndItsCSVSource
// holds its roles).
func TestThePythonRecipeNamesItsCommandAndItsValues(t *testing.T) {
	for _, c := range pythonGoldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenPythonRun(t)))
		r := plan.Recipe
		require.NoError(t, err)
		main := r.Main()
		assert.Equal(t, "python-job", main.Name, c.name)
		assert.Equal(t, maskedCommand("continuo-runtime", "run"), main.Command, c.name)
		env := map[string]string{}
		for _, e := range main.Env {
			env[e.Name] = e.Value
		}
		assert.Equal(t, "analytics.churn_score", env["NODE_ID"], c.name)
		assert.Equal(t, "churn_score", env["TABLE_NAME"], c.name)
		assert.Equal(t, "analytics", env["TARGET_SCHEMA"], c.name)
		assert.Equal(t, "1", env["TASK_ATTEMPT"], c.name)
		assert.Equal(t, "sha256:5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3ac0ffee5c3a", env["CONTENT_HASH"], c.name)
		assert.NotContains(t, env, "AWS_ACCESS_KEY_ID", c.name)
		assert.NotContains(t, env, "AWS_SECRET_ACCESS_KEY", c.name)
	}
}

// A Python node's dispatch for an operation it does not support, without an
// image, or with a secret_ref on a node type that allows none, is refused
// before any recipe.
func TestTaskRecipeRefusesWhatAPythonNodeDoesNotSupport(t *testing.T) {
	for _, op := range []string{"test", "full_refresh"} {
		spec := goldenPythonRun(t)
		spec.Operation = op
		_, err := goldenBuilder().TaskRecipe(spec)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, op)
	}
	spec := goldenPythonRun(t)
	spec.ImageTag = ""
	_, err := goldenBuilder().TaskRecipe(spec)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent, "no image")
	spec = goldenPythonRun(t)
	spec.NodeType, spec.SecretRef = "python-node", "continuo-api-crm"
	_, err = goldenBuilder().TaskRecipe(spec)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent, "a secret_ref on a node type that allows none")
}

// A dbt task's recipe names the parse cache of the project's image as an
// optional input, which the worker stages into the dbt container's target
// folder (the parse-cache scratch folder), and only the plan says where it is
// stored; no container of the recipe fetches it.
func TestTheRecipeOfADbtTaskNamesTheParseCacheAsAnOptionalInput(t *testing.T) {
	for _, c := range goldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenDbtRun(t)))
		require.NoError(t, err)
		require.NoError(t, plan.Check(), c.name)
		r := plan.Recipe
		assert.Equal(t, "dbt-job", r.Main().Name, c.name)
		assert.Equal(t, []recipe.File{{ID: model.ParseCacheInput, Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
			CacheKey:  "parse-cache/sales/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
			StampName: recipe.StampName{Path: "sales/parse-cache/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1/partial_parse.msgpack"}}},
			r.Inputs, c.name)
		assert.Empty(t, r.Outputs, c.name)
		assert.Equal(t, map[string]workerconn.FilePlace{model.ParseCacheInput: {
			Location: "s3://continuo-artifacts/tenants/default/projects/sales/parse-cache/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1/partial_parse.msgpack"}},
			plan.Files, c.name)
		for _, rc := range r.Containers {
			assert.NotContains(t, rc.Roles, csvSourceRole, "%s: container %s reads a store", c.name, rc.Name)
		}
	}
	for _, c := range pythonGoldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenPythonRun(t)))
		require.NoError(t, err)
		assert.Empty(t, plan.Recipe.Inputs, "%s: a Python node reads no parse cache", c.name)
		assert.Empty(t, plan.Files, c.name)
	}
}

// No Job pod of a kind that runs through the worker holds continuo's storage
// keys: no container of any task's recipe carries them as values, and only a
// python-csv node's python-job container, which reads its own CSV source,
// names the csv_source role.
func TestNoTaskRecipeHoldsStorageKeys(t *testing.T) {
	storageNames := []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}
	check := func(name string, r recipe.Recipe) {
		for _, rc := range r.Containers {
			for _, e := range rc.Env {
				assert.NotContains(t, storageNames, e.Name, "%s: container %s", name, rc.Name)
			}
			csvSource := name == "python-csv" && rc.Name == "python-job"
			assert.Equal(t, csvSource, slices.Contains(rc.Roles, csvSourceRole), "%s: container %s", name, rc.Name)
		}
	}
	for _, c := range goldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenDbtRun(t)))
		require.NoError(t, err)
		check(c.name, plan.Recipe)
	}
	for _, c := range pythonGoldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenPythonRun(t)))
		require.NoError(t, err)
		check(c.name, plan.Recipe)
	}
}

// A dispatch whose Job cannot run is refused before any recipe: one with no
// timeout, of a node type the vocabulary does not declare, or that overrides
// a seed's full refresh setting with no dependents check naming its relation.
func TestTaskRecipeRefusesADispatchWhoseJobCannotRun(t *testing.T) {
	spec := goldenDbtRun(t)
	spec.TimeoutSeconds = 0
	_, err := goldenBuilder().TaskRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrMalformedDispatch)
	spec = goldenDbtRun(t)
	spec.NodeType = "dbt-nonsense"
	_, err = goldenBuilder().TaskRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrInvalidNodeType)
	spec = goldenSeed(goldenDbtRun(t))
	spec.OverridesFullRefreshSetting = true
	_, err = goldenBuilder().TaskRecipe(spec)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent, "an override of the full refresh setting with no dependents check naming its relation")
}

func compareGolden(t *testing.T, name string, got []byte) {
	t.Helper()
	path := filepath.Join(goldenDir, name)
	got = append(got, '\n')
	if *updateGolden {
		require.NoError(t, os.WriteFile(path, got, 0o600))
	}
	want, err := os.ReadFile(path) //nolint:gosec // G304: path is one of this test's own golden files.
	require.NoError(t, err, "run the test with -update to write %s", path)
	assert.Equal(t, string(want), string(got), "%s differs; run the test with -update and review the change", path)
}
