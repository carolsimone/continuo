package k8s

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/service/artifacts"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

// envVarsByName returns a name->value map for a container's Env, for
// order-independent assertions.
func envVarsByName(env []corev1.EnvVar) map[string]string {
	out := make(map[string]string, len(env))
	for _, e := range env {
		out[e.Name] = e.Value
	}
	return out
}

// wantWarehouseEnvFrom is the envFrom source every dbt-running container must
// carry when VALIDATION_WAREHOUSE_SECRET=wh-secret (set via t.Setenv).
func wantWarehouseEnvFrom() []corev1.EnvFromSource {
	return []corev1.EnvFromSource{{
		SecretRef: &corev1.SecretEnvSource{
			LocalObjectReference: corev1.LocalObjectReference{Name: "wh-secret"},
		},
	}}
}

// TestBuildPodSpec_HydratesProdParseCache pins the production run Job's
// hydrate-parse-cache initContainer: image, command, env, volume wiring, and
// that the team container gains only the parse-cache mount — its env/command
// stay exactly what they were before this feature.
func TestBuildPodSpec_HydratesProdParseCache(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	t.Setenv("DOCKERHUB_USERNAME", "")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	params := JobParams{
		ProjectName: "service-1",
		ImageTag:    "abc123",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "orders",
	}
	command := params.NodeType.Command(params.TableName)
	wantCommand := append([]string(nil), command...)
	// Team container inline env is exactly the JobParams-derived vars; the
	// warehouse connection arrives via the warehouse-Secret envFrom.
	wantEnv := []corev1.EnvVar{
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
	}

	spec, err := buildPodSpec(params, command, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	require.Len(t, spec.InitContainers, 1, "expected exactly one initContainer")
	init := spec.InitContainers[0]
	assert.Equal(t, "hydrate-parse-cache", init.Name)
	assert.Equal(t, s3SidecarImage(), init.Image)
	assert.Equal(t, []string{"python", "/parse_cache_fetcher.py"}, init.Command)

	wantURI := artifacts.ParseCacheProdURI("continuo", "service-1", "abc123", "")
	gotInitEnv := envVarsByName(init.Env)
	assert.Equal(t, wantURI, gotInitEnv["PARSE_CACHE_S3_URI"])
	assert.Equal(t, "/parse-cache/partial_parse.msgpack", gotInitEnv["PARSE_CACHE_DEST"])
	for _, e := range s3CredEnvVars() {
		assert.Equal(t, e.Value, gotInitEnv[e.Name], "init container must forward s3CredEnvVars()")
	}
	// S3 creds must NEVER land on the team container.
	teamEnv := envVarsByName(spec.Containers[0].Env)
	for _, e := range s3CredEnvVars() {
		_, present := teamEnv[e.Name]
		assert.False(t, present, "team container must not receive S3 credential %s", e.Name)
	}

	assertDbtScratch(t, spec)

	assert.Equal(t, []string{"parse-cache /parse-cache"}, mountsOf(init))

	// The team container's command and env are those of a pod without the
	// parse cache.
	assert.Equal(t, wantCommand, spec.Containers[0].Command)
	assert.Equal(t, wantEnv, spec.Containers[0].Env)
	assert.Equal(t, wantWarehouseEnvFrom(), spec.Containers[0].EnvFrom,
		"dbt container attaches the warehouse Secret via envFrom")
}

// assertDbtScratch fails unless spec's dbt container has its scratch folders,
// and only those besides its /tmp: the parse-cache emptyDir at the project's
// target directory, where dbt writes its target and reads the parse cache,
// and the dbt-logs emptyDir at /dbt-logs.
func assertDbtScratch(t *testing.T, spec corev1.PodSpec) {
	t.Helper()
	assert.Equal(t, []string{"parse-cache", "dbt-logs"}, volumeNames(spec))
	for _, v := range spec.Volumes {
		assert.NotNil(t, v.EmptyDir, v.Name)
	}
	require.Len(t, spec.Containers, 1)
	assert.Equal(t, []string{"parse-cache /project/target", "dbt-logs /dbt-logs"}, mountsOf(spec.Containers[0]))
}

// TestBuildPodSpec_NoHydrationWithoutBucket pins that with S3_BUCKET unset
// (or empty) the pod has no init container: its dbt container keeps its
// scratch folders, and its target folder starts empty.
// A run of an image named by digest hydrates the parse cache the compile leg
// stored for that digest, never another image's cache under the same tag.
func TestBuildPodSpec_HydratesTheParseCacheOfTheImagesDigest(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	params := JobParams{ProjectName: "service-1", ImageTag: "abc123", ImageDigest: "sha256:6553655365536553655365536553655365536553655365536553655365536553",
		NodeType: pkg_model.NodeTypeDbtModel, TableName: "orders"}

	spec, err := buildPodSpec(params, params.NodeType.Command(params.TableName), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	require.Len(t, spec.InitContainers, 1)
	assert.Equal(t, "s3://continuo/service-1/parse-cache/sha256-6553655365536553655365536553655365536553655365536553655365536553/partial_parse.msgpack",
		envVarsByName(spec.InitContainers[0].Env)["PARSE_CACHE_S3_URI"])
}

func TestBuildPodSpec_NoHydrationWithoutBucket(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	params := JobParams{
		ProjectName: "service-1",
		ImageTag:    "abc123",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "orders",
	}
	spec, err := buildPodSpec(params, params.NodeType.Command(params.TableName), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	assert.Empty(t, spec.InitContainers)
	assertDbtScratch(t, spec)
}

// TestBuildSeedBuildPodSpec_HydratesCandidateParseCache mirrors the prod test
// for the seed-build Job, whose cache key is the release ID rather than the
// image tag.
func TestBuildSeedBuildPodSpec_HydratesCandidateParseCache(t *testing.T) {
	t.Setenv("S3_BUCKET", "continuo")
	t.Setenv("DOCKERHUB_USERNAME", "")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")

	p := validationParams()
	p.ReleaseID = "rel123"
	p.ProjectName = "service-1"
	command := []string{"dbt", "seed", "--select", p.TableName}
	wantCommand := append([]string(nil), command...)
	// Team container inline env is exactly the ValidationJobParams-derived vars
	// plus DBT_TARGET_SCHEMA; the warehouse connection arrives via the
	// warehouse-Secret envFrom.
	wantEnv := []corev1.EnvVar{
		{Name: "RELEASE_ID", Value: p.ReleaseID},
		{Name: "NODE_ID", Value: p.NodeID},
		{Name: "PROJECT_NAME", Value: p.ProjectName},
		{Name: "SCHEMA", Value: p.SchemaName},
		{Name: "TABLE_NAME", Value: p.TableName},
		{Name: "JOB_NAME", Value: p.JobName},
		{Name: "DBT_TARGET_SCHEMA", Value: p.CandidateSchema},
		{Name: "DBT_TARGET_PATH", Value: "/project/target"},
		{Name: "DBT_LOG_PATH", Value: "/dbt-logs"},
	}

	spec, err := buildSeedBuildPodSpec(p, command, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	require.Len(t, spec.InitContainers, 1)
	init := spec.InitContainers[0]
	assert.Equal(t, "hydrate-parse-cache", init.Name)
	assert.Equal(t, s3SidecarImage(), init.Image)
	assert.Equal(t, []string{"python", "/parse_cache_fetcher.py"}, init.Command)

	wantURI := artifacts.ParseCacheCandidateURI("continuo", "service-1", "rel123")
	gotInitEnv := envVarsByName(init.Env)
	assert.Equal(t, wantURI, gotInitEnv["PARSE_CACHE_S3_URI"])
	assert.Equal(t, "/parse-cache/partial_parse.msgpack", gotInitEnv["PARSE_CACHE_DEST"])
	for _, e := range s3CredEnvVars() {
		assert.Equal(t, e.Value, gotInitEnv[e.Name], "init container must forward s3CredEnvVars()")
	}
	// S3 creds must NEVER land on the team container.
	teamEnv := envVarsByName(spec.Containers[0].Env)
	for name := range teamEnv {
		assert.False(t, strings.HasPrefix(name, "AWS_") || strings.HasPrefix(name, "S3_"),
			"team container must not receive S3/AWS env var %s", name)
	}

	assertDbtScratch(t, spec)

	// The team container's command and env are those of a pod without the
	// parse cache.
	assert.Equal(t, wantCommand, spec.Containers[0].Command)
	assert.Equal(t, wantEnv, spec.Containers[0].Env)
	assert.Equal(t, wantWarehouseEnvFrom(), spec.Containers[0].EnvFrom,
		"dbt container attaches the warehouse Secret via envFrom")
}

// TestBuildSeedBuildPodSpec_NoHydrationWithoutBucket mirrors the prod
// no-bucket test for the seed-build Job.
func TestBuildSeedBuildPodSpec_NoHydrationWithoutBucket(t *testing.T) {
	t.Setenv("S3_BUCKET", "")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	p := validationParams()
	spec, err := buildSeedBuildPodSpec(p, []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)
	assert.Empty(t, spec.InitContainers)
	assertDbtScratch(t, spec)
}

// TestWarehouseSecretEnvFromDriftGuard pins the parity invariant: the compile
// rehearsal containers (compile + parse-prod/parse-candidate) and the run/seed
// pods attach the SAME warehouse-Secret envFrom source, and none of them
// carries any inline warehouse env. If any builder diverges, a hydrated
// partial-parse cache silently stops matching the run pod's actual connection
// and this test catches it.
func TestWarehouseSecretEnvFromDriftGuard(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	want, err := warehouseSecretEnvFrom("test")
	require.NoError(t, err)
	require.Equal(t, wantWarehouseEnvFrom(), want)

	runSpec, err := buildPodSpec(JobParams{
		ProjectName: "service-1",
		ImageTag:    "abc123",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "orders",
	}, pkg_model.NodeTypeDbtModel.Command("orders"), "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	seedSpec, err := buildSeedBuildPodSpec(validationParams(), []string{"dbt", "seed"}, "/project/target/partial_parse.msgpack")
	require.NoError(t, err)

	p := validationParams()
	p.ManifestS3URI = "s3://bucket/svc/rel/manifest.json"
	compileSpec, err := buildCompilePodSpec(p, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	require.NoError(t, err)

	containers := map[string]corev1.Container{
		"run team container":  runSpec.Containers[0],
		"seed team container": seedSpec.Containers[0],
	}
	for _, name := range []string{"compile", "parse-prod", "parse-prod-rehearsal", "parse-candidate", "parse-candidate-rehearsal"} {
		containers["compile initContainer "+name] = containerNamed(t, compileSpec, name)
	}
	// The compile extras, the parse checks and the upload run no dbt and get no
	// warehouse Secret.
	for _, name := range []string{"extras-script", "compile-extras", "parse-prod-check", "parse-candidate-check", "upload"} {
		assert.Empty(t, containerNamed(t, compileSpec, name).EnvFrom, name)
	}
	for label, ctr := range containers {
		assert.Equal(t, want, ctr.EnvFrom, "%s: warehouse-Secret envFrom drift", label)
		for _, e := range ctr.Env {
			assert.False(t, strings.HasPrefix(e.Name, "DBT_POSTGRES"),
				"%s: leftover fabricated warehouse env %s", label, e.Name)
			assert.False(t, strings.HasPrefix(e.Name, "POSTGRES_"),
				"%s: inline warehouse env %s must come from the Secret, not env", label, e.Name)
		}
	}
}

// TestBuildPodSpecFailsPermanentWithoutWarehouseSecret pins that a dbt Job is
// failed permanently, with an actionable reason, rather than launched with no
// warehouse connection at all.
func TestBuildPodSpecFailsPermanentWithoutWarehouseSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")
	_, err := buildPodSpec(JobParams{
		ProjectName: "service-1",
		ImageTag:    "abc123",
		NodeType:    pkg_model.NodeTypeDbtModel,
		TableName:   "orders",
	}, pkg_model.NodeTypeDbtModel.Command("orders"), "/project/target/partial_parse.msgpack")
	require.ErrorIs(t, err, events.ErrPermanent)
	require.Contains(t, err.Error(), "VALIDATION_WAREHOUSE_SECRET")
}
