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
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files under pkg/recipe/testdata")

// goldenDir holds the golden files execution-controller's recipe builder and
// the worker's Job builder are both held to.
const goldenDir = "../../../pkg/recipe/testdata"

// goldenDbtRun is the dispatch of the golden files: the second attempt of a
// dbt model's run, its image recorded by digest.
func goldenDbtRun(t *testing.T) deploy.JobSpec {
	t.Setenv("DOCKERHUB_USERNAME", "acme")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse")
	t.Setenv("JOB_SERVICE_ACCOUNT", "continuo-job")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	return deploy.JobSpec{
		JobName: "prod-sales-analytics-fct-orders-3f9c2a-a2", TaskID: "3f9c2a7e-0000-4000-8000-000000000001",
		RunID: "9a1b4f20-0000-4000-8000-000000000002", ScheduleName: "daily", ProjectName: "sales",
		SchemaName: "analytics", TableName: "fct_orders", NodeType: "dbt-model", ImageTag: "v42",
		ImageDigest: "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
		Operation:   "run", Attempt: 2, TimeoutSeconds: 3600,
	}
}

func goldenDeployer() *Deployer {
	return NewDeployer(newQueryTestClient(), "continuo-jobs", 15*time.Minute, 30*time.Minute)
}

// The recipe of a dbt run is the golden recipe the worker turns into a Job.
func TestTheRecipeOfADbtRunIsTheGoldenRecipe(t *testing.T) {
	spec := goldenDbtRun(t)
	r, err := goldenDeployer().RunRecipe(spec)
	require.NoError(t, err)
	require.NoError(t, r.Check(), "the worker can follow the recipe")
	raw, err := recipe.Encode(r)
	require.NoError(t, err)
	compareGolden(t, "dbt-run.recipe.json", raw)
}

// Today's Job of a dbt run is kept as a golden file, which the worker's test
// compares, apart from the planned changes, with the Job it builds from the
// golden recipe.
func TestExecutionControllersJobOfADbtRunIsTheGoldenJob(t *testing.T) {
	spec := goldenDbtRun(t)
	d := goldenDeployer()
	require.NoError(t, d.Deploy(context.Background(), spec))
	job, err := d.client.clientset.BatchV1().Jobs("continuo-jobs").Get(context.Background(), spec.JobName, metav1.GetOptions{})
	require.NoError(t, err)
	raw, err := json.MarshalIndent(job, "", "  ")
	require.NoError(t, err)
	compareGolden(t, "dbt-run.execution-controller-job.json", raw)
}

// The recipe carries what the Job needs and nothing that holds a key: no
// container of it reads object storage.
func TestTheRecipeOfADbtRunStagesNoParseCache(t *testing.T) {
	r, err := goldenDeployer().RunRecipe(goldenDbtRun(t))
	require.NoError(t, err)
	require.Len(t, r.Containers, 1, "only the dbt container: the parse cache is not staged")
	assert.Equal(t, "dbt-job", r.Main().Name)
	assert.Equal(t, []string{"continuo-warehouse"}, r.Main().Secrets)
	for _, e := range r.Main().Env {
		assert.NotContains(t, []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL"}, e.Name)
	}
}

// A dispatch the Job of which cannot run is refused before any recipe, as a
// launch of it is.
func TestRunRecipeRefusesWhatDeployRefuses(t *testing.T) {
	spec := goldenDbtRun(t)
	spec.TimeoutSeconds = 0
	_, err := goldenDeployer().RunRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrMalformedDispatch)
	spec = goldenDbtRun(t)
	spec.NodeType = "dbt-nonsense"
	_, err = goldenDeployer().RunRecipe(spec)
	assert.ErrorIs(t, err, deploy.ErrInvalidNodeType)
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
