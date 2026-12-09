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
	// A seed load on Trino: continuo-dbt runs the team's seed command with
	// the seed load macro, and the dependents check runs in report mode.
	{"seed-load-report", func(s deploy.JobSpec) deploy.JobSpec {
		s = goldenSeed(s)
		s.SeedLoadMacro = true
		s.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.LateBinding,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_eur"}}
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
			r, err := goldenDeployer().TaskRecipe(c.change(goldenDbtRun(t)))
			require.NoError(t, err)
			require.NoError(t, r.Check(), "the worker can follow the recipe")
			raw, err := recipe.Encode(r)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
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

// The recipe carries what the Job needs and nothing that holds a key: no
// container of it reads object storage.
func TestTheRecipeOfADbtTaskStagesNoParseCache(t *testing.T) {
	for _, c := range goldenCases {
		r, err := goldenDeployer().TaskRecipe(c.change(goldenDbtRun(t)))
		require.NoError(t, err)
		assert.Equal(t, "dbt-job", r.Main().Name, c.name)
		for _, rc := range r.Containers {
			assert.NotEqual(t, "hydrate-parse-cache", rc.Name, "%s: the parse cache is not staged", c.name)
			for _, e := range rc.Env {
				assert.NotContains(t, []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL"}, e.Name, c.name)
			}
		}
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
