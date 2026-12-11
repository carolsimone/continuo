package recipes

import (
	"testing"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recipeKinds builds the recipe, containers and scratch folders, of every
// Job kind the worker runs for execution-controller, with every storage
// setting present so each container that can carry the storage keys does.
func recipeKinds(t *testing.T) map[string]recipe.Recipe {
	t.Helper()
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/continuo-python-runtime-postgres:test")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "plain-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "plain-secret-key")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")

	recipes := map[string]recipe.Recipe{}
	add := func(kind string, r recipe.Recipe, err error) {
		t.Helper()
		require.NoError(t, err, kind)
		recipes[kind] = r
	}

	dbt := taskParamsOf(attemptSpec(pkg_model.NodeTypeDbtModel, "v42"), pkg_model.NodeTypeDbtModel)
	r, err := dbtTaskRecipe(dbt, pkg_model.NodeTypeDbtModel.Command(dbt.TableName), "/project/target/partial_parse.msgpack")
	add("task dbt", r, err)

	seedCmd := []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}
	for _, mode := range []seedreload.DependentsCheckMode{seedreload.CheckMode, seedreload.ReportMode} {
		r, err = dbtTaskRecipe(seedLoadParams(mode), seedCmd, "/project/target/partial_parse.msgpack")
		add("task dbt seed, dependents check in "+string(mode)+" mode", r, err)
	}
	r, err = dbtTaskRecipe(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	add("task dbt seed, full refresh that overrides +full_refresh: false", r, err)
	r, err = dbtTaskRecipe(trinoSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	add("task dbt seed, seed load macro", r, err)

	r, err = pythonTaskRecipe(pythonParams())
	add("task python-node", r, err)
	r, err = pythonTaskRecipe(csvParams())
	add("task python-csv", r, err)

	for _, op := range pkg_model.ValidationOps() {
		p := validationParams()
		p.ValidationOp = string(op)
		r, err = validationRecipe(p)
		add("validation "+string(op), r, err)
	}

	seedBuild := seedOverlayParams()
	seedBuild.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
		Relation: "analytics.fx"}
	r, err = seedBuildRecipe(seedBuild, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	add("seed-build of a fix's release check", r, err)
	seedBuild.SourceOverlayURI = ""
	r, err = seedBuildRecipe(seedBuild, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	add("seed-build", r, err)

	compile := legParams{
		ProjectName:         "core",
		ImageTag:            "abc123",
		ReleaseID:           "rel-1",
		ManifestS3URI:       "s3://continuo/core/rel-1/manifest.json",
		CandidateSchema:     "_candidate_rel1",
		ParseProdS3URI:      "s3://continuo/core/rel-1/parse/prod.msgpack",
		ParseCandidateS3URI: "s3://continuo/core/rel-1/parse/candidate.msgpack",
		SourceOverlayURI:    "s3://continuo/core/rel-1/source-overlay.tar.gz",
	}
	r, err = compileRecipe(compile, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	add("compile of a fix's release check", r, err)
	compile.SourceOverlayURI = ""
	r, err = compileRecipe(compile, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	add("compile", r, err)

	p, err := schemaJobPod(ensureSchemaOp, "_candidate_rel1")
	add("schema Job", p.recipe(), err)

	p, err = dropPod("analytics", "seed_fx_rates_eur", []string{"reporting.fx_rates_view"})
	add("drop dependents", p.recipe(), err)
	return recipes
}

// No container of any recipe carries a credential as a plain value: a Job
// object is readable by anyone who can read Jobs, so a storage key reaches a
// container only as a key of a Secret.
func TestRecipeContainersCarryNoPlainCredentials(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		t.Run(kind, func(t *testing.T) {
			for _, c := range r.Containers {
				for _, e := range c.Env {
					assert.NotContains(t, pkgconfig.CredentialVars, e.Name, "container %s carries %s as a plain value", c.Name, e.Name)
				}
			}
		})
	}
}

// The storage keys of a container are keys of the Secret JOB_S3_SECRET_NAME
// names, under the keys the chart sets.
func TestStorageKeysComeFromTheJobSecret(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "plain-access-key")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")

	t.Run("default keys", func(t *testing.T) {
		t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "")
		t.Setenv("JOB_S3_SECRET_ACCESS_KEY_KEY", "")
		var c recipe.Container
		withStorageKeys(&c)
		assert.Equal(t, []recipe.SecretKey{
			{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "AWS_ACCESS_KEY_ID"},         //nolint:gosec // G101: names of a Secret and its key, not a value
			{Env: "AWS_SECRET_ACCESS_KEY", Secret: "continuo-job-s3", Key: "AWS_SECRET_ACCESS_KEY"}, //nolint:gosec // G101: names of a Secret and its key, not a value
		}, c.SecretKeys)
		for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
			assert.NotContains(t, envMap(c.Env), name, "a key is never a plain value")
		}
	})

	t.Run("keys named by the environment", func(t *testing.T) {
		t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "access")
		t.Setenv("JOB_S3_SECRET_ACCESS_KEY_KEY", "secret")
		var c recipe.Container
		withStorageKeys(&c)
		id, ok := secretKeyFor(c, "AWS_ACCESS_KEY_ID")
		require.True(t, ok)
		secret, ok := secretKeyFor(c, "AWS_SECRET_ACCESS_KEY")
		require.True(t, ok)
		assert.Equal(t, "access", id.Key)
		assert.Equal(t, "secret", secret.Key)
	})
}

// Without a Job Secret a container carries no storage key and uses the SDK's
// default credential chain; the endpoint and region stay plain values.
func TestNoStorageKeysWithoutAJobSecret(t *testing.T) {
	t.Setenv("JOB_S3_SECRET_NAME", "")
	t.Setenv("AWS_ACCESS_KEY_ID", "plain-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "plain-secret-key")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")

	var c recipe.Container
	withStorageKeys(&c)
	assert.False(t, setsEnv(c, "AWS_ACCESS_KEY_ID"))
	assert.False(t, setsEnv(c, "AWS_SECRET_ACCESS_KEY"))
	assert.Equal(t, []recipe.EnvVar{{Name: "S3_ENDPOINT_URL", Value: "http://minio:9000"}, {Name: "AWS_DEFAULT_REGION", Value: "us-east-2"}}, c.Env)
}

// Every recipe of every kind is one the worker can follow.
func TestEveryRecipeKindIsOneTheWorkerCanFollow(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		r.Job = recipe.Job{Name: "job", Kind: recipe.KindTask, StartTimeoutSeconds: 1, DeadlineSeconds: 1}
		assert.NoError(t, r.Check(), kind)
	}
}
