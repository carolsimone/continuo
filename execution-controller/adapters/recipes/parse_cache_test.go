package recipes

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A dbt task's pod is its dbt container alone, whether or not the install
// keeps parse caches: the container runs the command as it is, with exactly
// the task's environment and the paths of its scratch folders, the warehouse
// Secret and no storage keys, since the worker stages the parse cache.
func TestDbtTaskPod_TheDbtContainerRunsTheCommandWithItsEnvAndScratchFolders(t *testing.T) {
	for _, bucket := range []string{"continuo", ""} {
		t.Run("S3_BUCKET="+bucket, func(t *testing.T) {
			t.Setenv("S3_BUCKET", bucket)
			t.Setenv("DOCKERHUB_USERNAME", "")
			t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
			t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
			t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

			params := taskParams{
				ProjectName: "service-1",
				ImageTag:    "abc123",
				NodeType:    pkg_model.NodeTypeDbtModel,
				TableName:   "orders",
			}
			command := params.NodeType.Command(params.TableName)

			r, err := dbtTaskRecipe(params, command, "/project/target/partial_parse.msgpack")
			require.NoError(t, err)

			assert.Equal(t, []string{"dbt-job"}, containerNames(r.Containers), "no init container")
			assertDbtScratch(t, r)
			main := r.Main()
			assert.Equal(t, command, main.Command)
			assert.Equal(t, []recipe.EnvVar{
				{Name: "TASK_ID", Value: params.TaskID},
				{Name: "TASK_ATTEMPT", Value: "0"},
				{Name: "SCHEDULE_ID", Value: params.RunID},
				{Name: "SCHEDULE_NAME", Value: params.ScheduleName},
				{Name: "PROJECT_NAME", Value: params.ProjectName},
				{Name: "SCHEMA", Value: params.SchemaName},
				{Name: "TABLE_NAME", Value: params.TableName},
				{Name: "JOB_NAME", Value: params.JobName},
				{Name: "DBT_TARGET_PATH", Value: "/project/target"},
				{Name: "DBT_LOG_PATH", Value: "/dbt-logs"},
			}, main.Env)
			assert.Empty(t, main.SecretKeys, "the dbt container holds no storage keys")
			assert.Equal(t, wantWarehouseSecrets(), main.Secrets, "the dbt container gets the warehouse Secret")
		})
	}
}

// assertDbtScratch fails unless r's dbt container has its scratch folders,
// and only those besides its /tmp: the parse-cache scratch folder at the
// project's target directory, where dbt writes its target and reads the parse
// cache, and the dbt-logs scratch folder at /dbt-logs.
func assertDbtScratch(t *testing.T, r recipe.Recipe) {
	t.Helper()
	assert.Equal(t, []string{"parse-cache", "dbt-logs"}, scratchNames(r))
	assert.Equal(t, []string{"parse-cache /project/target", "dbt-logs /dbt-logs"}, mountsOf(r.Main()))
}

// A run of an image named by digest reads the parse cache the compile leg
// stored for that digest, never another image's cache under the same tag;
// a run of an image named by tag reads the tag's.
func TestTaskRecipe_NamesTheParseCacheOfTheImagesDigestOrTag(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	const digest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	for want, image := range map[string]string{
		"s3://continuo/service-1/parse-cache/sha256-" + digest[len("sha256:"):] + "/partial_parse.msgpack": digest,
		artifacts.ParseCacheProdURI("continuo", "service-1", "3f9c2a7e1b0d", ""):                           "",
	} {
		spec := attemptSpec(pkg_model.NodeTypeDbtModel, "3f9c2a7e1b0d")
		spec.ImageDigest = image

		plan, err := testBuilder().TaskRecipe(spec)
		require.NoError(t, err)

		require.Len(t, plan.Recipe.Inputs, 1)
		assert.Equal(t, want, plan.Files[plan.Recipe.Inputs[0].ID].Location, "digest %q", image)
	}
}

// Without a bucket a dbt task's recipe names no parse cache: dbt parses the
// project in full.
func TestTaskRecipe_NamesNoParseCacheWithoutABucket(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	plan, err := testBuilder().TaskRecipe(attemptSpec(pkg_model.NodeTypeDbtModel, "v42"))
	require.NoError(t, err)
	assert.Empty(t, plan.Recipe.Inputs)
	assert.Empty(t, plan.Files)
}

// A seed build names the release's candidate parse cache as an optional
// input, which the worker stages into the dbt container's target folder
// before every container, one copy for every seed build of the release; no
// container of the pod holds storage keys, and the team container's command
// and env are those of a pod without the parse cache.
func TestSeedBuildPod_StagesTheCandidateParseCache(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	t.Setenv("DOCKERHUB_USERNAME", "")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	p := validationParams()
	p.ReleaseID = "rel123"
	p.ProjectName = "service-1"
	command := []string{"dbt", "seed", "--select", p.TableName}

	plan, err := seedBuildPod(p, command, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	r := plan.pod.recipe()

	assert.Empty(t, initsOf(r))
	assert.Equal(t, []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
		CacheKey:  "parse-cache/service-1/candidate/rel123",
		StampName: recipe.StampName{Release: "rel123", Path: "service-1/partial_parse.candidate.msgpack"}}}, plan.inputs)
	assert.Equal(t, artifacts.ParseCacheCandidateURI("continuo", "service-1", "rel123"), plan.files["parse-cache"].Location)
	main := r.Main()
	for name := range envMap(main.Env) {
		assert.False(t, strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "S3_"),
			"team container must not receive S3/AWS env var %s", name)
	}
	assert.Empty(t, main.SecretKeys)
	assertDbtScratch(t, r)
	assert.Equal(t, command, main.Command)
	assert.Equal(t, []recipe.EnvVar{
		{Name: "RELEASE_ID", Value: p.ReleaseID},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "PROJECT_NAME", Value: p.ProjectName},
		{Name: "SCHEMA", Value: p.SchemaName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "JOB_NAME", Value: p.JobName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
		{Name: "DBT_TARGET_PATH", Value: "/project/target"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-logs"},
	}, main.Env)
	assert.Equal(t, wantWarehouseSecrets(), main.Secrets, "the dbt container gets the warehouse Secret")
}

// Without a bucket a seed build names no parse cache and keeps its scratch
// folders.
func TestSeedBuildPod_NamesNoParseCacheWithoutABucket(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	plan, err := seedBuildPod(validationParams(), []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	r := plan.pod.recipe()
	assert.Empty(t, initsOf(r))
	assert.Empty(t, plan.inputs)
	assertDbtScratch(t, r)
}

// The compile's parse containers and the dbt containers of a task and a seed
// build get the SAME warehouse Secret, and none of them carries an inline
// warehouse value. If any builder diverges, a staged parse cache silently
// stops matching the task's actual connection and this test catches it.
func TestTheWarehouseSecretIsTheSameInEveryDbtContainer(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	want, err := warehouseSecret("test")
	require.NoError(t, err)
	require.Equal(t, wantWarehouseSecrets(), []string{want})

	run, err := dbtTaskRecipe(taskParams{
		ProjectName: "service-1",
		ImageTag:    "abc123",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "orders",
	}, pkg_model.NodeTypeDbtModel.Command("orders"), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	seed, err := seedBuildRecipe(validationParams(), []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	p := validationParams()
	p.ManifestS3URI = "s3://bucket/svc/rel/manifest.json"
	compile, err := compileRecipe(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)

	containers := map[string]recipe.Container{
		"run team container":  run.Main(),
		"seed team container": seed.Main(),
	}
	for _, name := range []string{"compile", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		containers["compile initContainer "+name] = containerNamed(t, compile, name)
	}
	// The compile extras, the parse checks and the outputs container run no dbt
	// and get no warehouse Secret.
	for _, name := range []string{"extras-script", "compile-extras", "parse-prod-check", "parse-candidate-check", "outputs"} {
		assert.Empty(t, containerNamed(t, compile, name).Secrets, name)
	}
	for label, c := range containers {
		assert.Equal(t, wantWarehouseSecrets(), c.Secrets, "%s: warehouse Secret drift", label)
		for _, e := range c.Env {
			assert.False(t, strings.HasPrefix(e.Name, "DBT_POSTGRES"),
				"%s: leftover fabricated warehouse env %s", label, e.Name)
			assert.False(t, strings.HasPrefix(e.Name, "POSTGRES_"),
				"%s: inline warehouse env %s must come from the Secret, not env", label, e.Name)
		}
	}
}

// A dbt task is refused permanently, with an actionable reason, rather than
// written with no warehouse connection at all.
func TestTaskRecipeIsPermanentWithoutAWarehouseSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")
	_, err := testBuilder().TaskRecipe(deploy.JobSpec{
		JobName:        "run-orders",
		ProjectName:    "service-1",
		ImageTag:       "abc123",
		NodeType:       string(pkg_model.NodeTypeDbtModel),
		TableName:      "orders",
		TimeoutSeconds: 3600,
	})
	require.ErrorIs(t, err, events.ErrPermanent)
	require.Contains(t, err.Error(), "VALIDATION_WAREHOUSE_SECRET")
}
