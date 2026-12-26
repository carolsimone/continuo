package recipes

import (
	"strings"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A dbt task's pod is the mask-setup step and its dbt container, whether or
// not the install keeps parse caches: the container runs the command as it
// is, under mask, with exactly the task's environment and the paths of its
// scratch folders, the warehouse Secret and no storage keys, since the worker
// stages the parse cache.
func TestDbtTaskPod_TheDbtContainerRunsTheCommandWithItsEnvAndScratchFolders(t *testing.T) {
	for _, bucket := range []string{"continuo", ""} {
		t.Run("S3_BUCKET="+bucket, func(t *testing.T) {
			t.Setenv("S3_BUCKET", bucket)
			t.Setenv("DOCKERHUB_USERNAME", "")
			t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")

			params := taskParams{
				ProjectName: "service-1",
				ImageTag:    "abc123",
				NodeType:    pkg_model.NodeTypeDbtModel,
				TableName:   "orders",
			}
			command := params.NodeType.Command(params.TableName)

			r, err := dbtTaskRecipe(params, command, "/project/target/partial_parse.msgpack")
			require.NoError(t, err)

			assert.Equal(t, []string{recipe.MaskSetupContainer, "dbt-job"}, containerNames(r.Containers),
				"the only init container copies mask into the pod")
			assertDbtScratch(t, r)
			main := r.Main()
			assert.Equal(t, maskedCommand(command...), main.Command)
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
				{Name: "DBT_LOG_PATH", Value: "/continuo/telemetry"},
				{Name: "DO_NOT_TRACK", Value: "1"}, {Name: "DBT_SEND_ANONYMOUS_USAGE_STATS", Value: "false"},
				{Name: "CONTINUO_NODE_TELEMETRY_FOLDER", Value: "/continuo/telemetry"},
				{Name: "DBT_ENGINE_LOG_PATH", Value: "/continuo/telemetry"},
				{Name: "DBT_LOG_FORMAT_FILE", Value: "json"}, {Name: "DBT_ENGINE_LOG_FORMAT_FILE", Value: "json"},
				{Name: "DBT_LOG_LEVEL_FILE", Value: "debug"}, {Name: "DBT_ENGINE_LOG_LEVEL_FILE", Value: "debug"},
				{Name: "DBT_LOG_FILE_MAX_BYTES", Value: "10485760"}, {Name: "DBT_ENGINE_LOG_FILE_MAX_BYTES", Value: "10485760"},
			}, main.Env)
			assert.Equal(t, wantLogin(), main.Roles, "the dbt container names the project's login, and no storage keys")
		})
	}
}

// assertDbtScratch fails unless r's dbt container has its scratch folders,
// and only those besides its /tmp: the parse-cache scratch folder at the
// project's target directory, where dbt writes its target and reads the parse
// cache, the telemetry folder, where dbt writes its log, and the folder the
// setup step copies mask into.
func assertDbtScratch(t *testing.T, r recipe.Recipe) {
	t.Helper()
	assert.Equal(t, []string{"parse-cache", "telemetry", "continuo-bin"}, scratchNames(r))
	assert.Equal(t, []string{"parse-cache /project/target", "telemetry /continuo/telemetry", "continuo-bin /continuo-bin ro"}, mountsOf(r.Main()))
}

// A run of an image named by digest reads the parse cache the compile leg
// stored for that digest, never another image's cache under the same tag;
// a run of an image named by tag reads the tag's.
func TestTaskRecipe_NamesTheParseCacheOfTheImagesDigestOrTag(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	const digest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	for want, image := range map[string]string{
		"s3://continuo/tenants/acme/projects/service-1/parse-cache/sha256-" + digest[len("sha256:"):] + "/partial_parse.msgpack": digest,
		"s3://continuo/tenants/acme/projects/service-1/parse-cache/3f9c2a7e1b0d/partial_parse.msgpack":                           "",
	} {
		spec := attemptSpec(pkg_model.NodeTypeDbtModel, "3f9c2a7e1b0d")
		spec.TenantID = "acme"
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
// before that container runs, one copy for every seed build of the release, which
// continuo-dbt's copy of the project takes along; no container of the pod
// holds storage keys.
func TestSeedBuildPod_StagesTheCandidateParseCache(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	t.Setenv("DOCKERHUB_USERNAME", "")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")

	p := validationParams()
	p.TenantID = "acme"
	p.ReleaseID = "rel123"
	p.ProjectName = "service-1"
	command := []string{"dbt", "seed", "--select", p.TableName}

	plan, err := seedBuildPod(p, command, "/project/target/partial_parse.msgpack", "postgres")
	require.NoError(t, err)
	r := plan.pod.recipe()

	assert.Equal(t, []string{recipe.MaskSetupContainer}, containerNames(initsOf(r)))
	assert.Equal(t, []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
		CacheKey:  "parse-cache/service-1/candidate/rel123",
		StampName: recipe.StampName{Release: "rel123", Path: "service-1/partial_parse.candidate.msgpack"}}}, plan.inputs)
	assert.Equal(t, "s3://continuo/tenants/acme/projects/service-1/rel123/partial_parse.candidate.msgpack", plan.files["parse-cache"].Location)
	main := r.Main()
	for name := range envMap(main.Env) {
		assert.False(t, strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "S3_"),
			"team container must not receive S3/AWS env var %s", name)
	}
	assert.Equal(t, wantLogin(), main.Roles, "the project's login, and no storage keys")
	assertSeedBuildScratch(t, r)
	assert.Equal(t, maskedCommand(append([]string{"/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=postgres", "--"}, command...)...), main.Command)
	assert.Equal(t, []recipe.EnvVar{
		{Name: "RELEASE_ID", Value: p.ReleaseID},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "PROJECT_NAME", Value: p.ProjectName},
		{Name: "SCHEMA", Value: p.SchemaName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "JOB_NAME", Value: p.JobName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
		{Name: "DBT_TARGET_PATH", Value: "/work/project/target"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-logs"},
		{Name: "DO_NOT_TRACK", Value: "1"}, {Name: "DBT_SEND_ANONYMOUS_USAGE_STATS", Value: "false"},
	}, main.Env)
	assert.Equal(t, wantLogin(), main.Roles, "the dbt container names the project's login")
}

// assertSeedBuildScratch fails unless r's dbt container, a seed build's, has
// its scratch folders, and only those besides its /tmp: the parse cache at the
// project's target directory, which continuo-dbt's copy takes along, its log
// folder, the workdir continuo-dbt copies the project into, and the folder
// the setup step copies mask and continuo-dbt into.
func assertSeedBuildScratch(t *testing.T, r recipe.Recipe) {
	t.Helper()
	assert.Equal(t, []string{"parse-cache", "dbt-logs", "workdir-dbt-job", "continuo-bin"}, scratchNames(r))
	assert.Equal(t, []string{"parse-cache /project/target", "dbt-logs /dbt-logs", "workdir-dbt-job /work",
		"continuo-bin /continuo-bin ro"}, mountsOf(r.Main()))
}

// Without a bucket a seed build names no parse cache and keeps its scratch
// folders.
func TestSeedBuildPod_NamesNoParseCacheWithoutABucket(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	plan, err := seedBuildPod(validationParams(), []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack", "postgres")
	require.NoError(t, err)
	r := plan.pod.recipe()
	assert.Equal(t, []string{recipe.MaskSetupContainer}, containerNames(initsOf(r)))
	assert.Empty(t, plan.inputs)
	assertSeedBuildScratch(t, r)
}

// The compile's parse containers and the dbt containers of a task and a seed
// build name the SAME login, and none of them carries an inline warehouse
// value. If any builder diverges, a staged parse cache silently stops matching
// the task's actual connection and this test catches it.
func TestTheLoginIsTheSameInEveryDbtContainer(t *testing.T) {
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
	p.ManifestS3URI = "s3://bucket/tenants/default/projects/svc/rel/manifest.json"
	compile, err := compileRecipe(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)

	containers := map[string]recipe.Container{
		"run team container":  run.Main(),
		"seed team container": seed.Main(),
	}
	for _, name := range []string{"compile", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		containers["compile initContainer "+name] = containerNamed(t, compile, name)
	}
	// The compile extras and the parse checks run no dbt and name no login.
	for _, name := range []string{"extras-script", "compile-extras", "parse-prod-check", "parse-candidate-check"} {
		assert.Empty(t, containerNamed(t, compile, name).Roles, name)
	}
	for label, c := range containers {
		assert.Equal(t, wantLogin(), c.Roles, "%s: login drift", label)
		for _, e := range c.Env {
			assert.False(t, strings.HasPrefix(e.Name, "DBT_POSTGRES"),
				"%s: leftover fabricated warehouse env %s", label, e.Name)
			assert.False(t, strings.HasPrefix(e.Name, "POSTGRES_"),
				"%s: inline warehouse env %s must come from the Secret, not env", label, e.Name)
		}
	}
}
