package k8s

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files under pkg/recipe/testdata")

// goldenDir holds the golden files execution-controller's recipe builder and
// the worker's Job builder are both held to.
const goldenDir = "../../../pkg/recipe/testdata"

// goldenDbtRun is the dispatch of the dbt-run golden files: the second
// attempt of a dbt model's run, its image recorded by digest.
func goldenDbtRun(t *testing.T) deploy.JobSpec {
	t.Setenv("DOCKERHUB_USERNAME", "acme")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse")
	t.Setenv("JOB_SERVICE_ACCOUNT", "continuo-job")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41")
	t.Setenv("S3_SIDECAR_IMAGE", "ghcr.io/carolsimone/continuo-s3-sidecar@sha256:5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1")
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07")
	return deploy.JobSpec{
		JobName: "prod-sales-analytics-fct-orders-3f9c2a-a2", TaskID: "3f9c2a7e-0000-4000-8000-000000000001",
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
	{"dbt-build", func(s deploy.JobSpec) deploy.JobSpec { s.Operation = "build"; return s }},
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
	t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "s3-access-key-id")
	t.Setenv("JOB_S3_SECRET_ACCESS_KEY_KEY", "s3-secret-access-key")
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
	{"python-node", func(s deploy.JobSpec) deploy.JobSpec { return s }},
	// A python-csv node reads its CSV itself, with the Job storage keys.
	{"python-csv", func(s deploy.JobSpec) deploy.JobSpec { s.NodeType = "python-csv"; return s }},
	// A python-api node gets its own continuo-api-<name> Secret, and a build
	// dispatches as a run.
	{"python-api", func(s deploy.JobSpec) deploy.JobSpec {
		s.NodeType, s.SecretRef, s.Operation = "python-api", "continuo-api-crm", "build"
		return s
	}},
}

func goldenDeployer() *Deployer {
	return NewDeployer(newQueryTestClient(), "continuo-jobs", 15*time.Minute, 30*time.Minute)
}

// The recipe of each kind of dbt task is its golden recipe, which the worker
// turns into a Job.
func TestTheRecipeOfEachDbtTaskIsItsGoldenRecipe(t *testing.T) {
	for _, c := range goldenCases {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenDeployer().TaskRecipe(c.change(goldenDbtRun(t)))
			r := plan.Recipe
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// The recipe of each Python kind is its golden recipe, which the worker turns
// into a Job.
func TestTheRecipeOfEachPythonKindIsItsGoldenRecipe(t *testing.T) {
	for _, c := range pythonGoldenCases {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenDeployer().TaskRecipe(c.change(goldenPythonRun(t)))
			r := plan.Recipe
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// Today's Job of each Python kind is kept as a golden file, which the
// worker's test compares, apart from the planned changes, with the Job it
// builds from the golden recipe.
func TestExecutionControllersJobOfEachPythonKindIsItsGoldenJob(t *testing.T) {
	for _, c := range pythonGoldenCases {
		t.Run(c.name, func(t *testing.T) {
			spec := c.change(goldenPythonRun(t))
			d := goldenDeployer()
			require.NoError(t, d.Deploy(context.Background(), spec))
			job, err := d.client.clientset.BatchV1().Jobs("continuo-jobs").Get(context.Background(), spec.JobName, metav1.GetOptions{})
			require.NoError(t, err)
			raw, err := json.MarshalIndent(job, "", "  ")
			require.NoError(t, err)
			compareGolden(t, c.name+".execution-controller-job.json", raw)
		})
	}
}

// A Python node's recipe names its command, continuo-runtime run, rather than
// relying on the image's own start command, and carries the run's values: a
// python-csv node's storage keys by Secret and key, never by value.
func TestThePythonRecipeNamesItsCommandAndItsValues(t *testing.T) {
	for _, c := range pythonGoldenCases {
		plan, err := goldenDeployer().TaskRecipe(c.change(goldenPythonRun(t)))
		r := plan.Recipe
		require.NoError(t, err)
		main := r.Main()
		assert.Equal(t, "python-job", main.Name, c.name)
		assert.Equal(t, []string{"continuo-runtime", "run"}, main.Command, c.name)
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
	plan, err := goldenDeployer().TaskRecipe(goldenPythonRun(t))
	r := plan.Recipe
	require.NoError(t, err)
	assert.Equal(t, []string{"continuo-warehouse"}, r.Main().Secrets, "python-node: the warehouse Secret only")
	assert.Empty(t, r.Main().SecretKeys, "python-node: no storage keys")

	csv := goldenPythonRun(t)
	csv.NodeType = "python-csv"
	plan, err = goldenDeployer().TaskRecipe(csv)
	r = plan.Recipe
	require.NoError(t, err)
	assert.Equal(t, []recipe.SecretKey{
		{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "s3-access-key-id"},         //nolint:gosec // G101: names of a Secret and its key, not a value
		{Env: "AWS_SECRET_ACCESS_KEY", Secret: "continuo-job-s3", Key: "s3-secret-access-key"}, //nolint:gosec // G101: names of a Secret and its key, not a value
	}, r.Main().SecretKeys, "python-csv: the Job storage keys, by Secret and key")

	api := goldenPythonRun(t)
	api.NodeType, api.SecretRef = "python-api", "continuo-api-crm"
	plan, err = goldenDeployer().TaskRecipe(api)
	r = plan.Recipe
	require.NoError(t, err)
	assert.Equal(t, []string{"continuo-api-crm", "continuo-warehouse"}, r.Main().Secrets,
		"python-api: its API Secret first, so a warehouse key wins a duplicate name")
}

// A Python node's dispatch for an operation it does not support, or without
// an image, is refused before any recipe, as a launch of it is.
func TestTaskRecipeRefusesWhatAPythonNodeDoesNotSupport(t *testing.T) {
	for _, op := range []string{"test", "full_refresh"} {
		spec := goldenPythonRun(t)
		spec.Operation = op
		_, err := goldenDeployer().TaskRecipe(spec)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, op)
	}
	spec := goldenPythonRun(t)
	spec.ImageTag = ""
	_, err := goldenDeployer().TaskRecipe(spec)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent, "no image")
	spec = goldenPythonRun(t)
	spec.NodeType, spec.SecretRef = "python-node", "continuo-api-crm"
	_, err = goldenDeployer().TaskRecipe(spec)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent, "a secret_ref on a node type that allows none")
}

// Today's Job of each kind of dbt task is kept as a golden file, which the
// worker's test compares, apart from the planned changes, with the Job it
// builds from the golden recipe.
func TestExecutionControllersJobOfEachDbtTaskIsItsGoldenJob(t *testing.T) {
	for _, c := range goldenCases {
		t.Run(c.name, func(t *testing.T) {
			spec := c.change(goldenDbtRun(t))
			d := goldenDeployer()
			require.NoError(t, d.Deploy(context.Background(), spec))
			job, err := d.client.clientset.BatchV1().Jobs("continuo-jobs").Get(context.Background(), spec.JobName, metav1.GetOptions{})
			require.NoError(t, err)
			raw, err := json.MarshalIndent(job, "", "  ")
			require.NoError(t, err)
			compareGolden(t, c.name+".execution-controller-job.json", raw)
		})
	}
}

// In place of the hydrate-parse-cache init container, a dbt task's recipe
// names the parse cache of the project's image as an optional input, which
// the worker stages into the dbt container's target folder (the parse-cache
// scratch folder), and only the plan says where it is stored.
func TestTheRecipeOfADbtTaskNamesTheParseCacheAsAnOptionalInput(t *testing.T) {
	for _, c := range goldenCases {
		plan, err := goldenDeployer().TaskRecipe(c.change(goldenDbtRun(t)))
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
			Location: "s3://continuo-artifacts/sales/parse-cache/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1/partial_parse.msgpack"}},
			plan.Files, c.name)
		for _, rc := range r.Containers {
			assert.NotEqual(t, "hydrate-parse-cache", rc.Name, c.name)
		}
	}
	for _, c := range pythonGoldenCases {
		plan, err := goldenDeployer().TaskRecipe(c.change(goldenPythonRun(t)))
		require.NoError(t, err)
		assert.Empty(t, plan.Recipe.Inputs, "%s: a Python node reads no parse cache", c.name)
		assert.Empty(t, plan.Files, c.name)
	}
}

// No Job pod of a kind that runs through the worker holds continuo's storage
// keys: no container of any task's recipe reads them, by value or from the
// Job storage Secret, apart from a python-csv node's python-job container,
// which reads its own CSV source with them.
func TestNoTaskRecipeHoldsStorageKeys(t *testing.T) {
	storageNames := []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"}
	check := func(name string, r recipe.Recipe) {
		for _, rc := range r.Containers {
			for _, e := range rc.Env {
				assert.NotContains(t, storageNames, e.Name, "%s: container %s", name, rc.Name)
			}
			assert.NotContains(t, rc.Secrets, "continuo-job-s3", "%s: container %s reads the Job storage Secret whole", name, rc.Name)
			if name == "python-csv" && rc.Name == "python-job" {
				continue
			}
			assert.Empty(t, rc.SecretKeys, "%s: container %s reads keys of a Secret", name, rc.Name)
		}
	}
	for _, c := range goldenCases {
		plan, err := goldenDeployer().TaskRecipe(c.change(goldenDbtRun(t)))
		require.NoError(t, err)
		check(c.name, plan.Recipe)
	}
	for _, c := range pythonGoldenCases {
		plan, err := goldenDeployer().TaskRecipe(c.change(goldenPythonRun(t)))
		require.NoError(t, err)
		check(c.name, plan.Recipe)
	}
}

// A dispatch the Job of which cannot run is refused before any recipe, as a
// launch of it is.
func TestTaskRecipeRefusesWhatDeployRefuses(t *testing.T) {
	spec := goldenDbtRun(t)
	spec.TimeoutSeconds = 0
	_, err := goldenDeployer().TaskRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrMalformedDispatch)
	spec = goldenDbtRun(t)
	spec.NodeType = "dbt-nonsense"
	_, err = goldenDeployer().TaskRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrInvalidNodeType)
	spec = goldenSeed(goldenDbtRun(t))
	spec.OverridesFullRefreshSetting = true
	_, err = goldenDeployer().TaskRecipe(spec)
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
