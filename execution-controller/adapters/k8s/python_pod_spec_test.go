package k8s

import (
	"context"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// pythonParams returns JobParams for a python-node run task.
func pythonParams() JobParams {
	return JobParams{
		JobName:     "run-py-probe",
		TaskID:      "task-1",
		RunID:       "sched-1",
		ProjectName: "svc-py",
		SchemaName:  "analytics",
		TableName:   "py_probe",
		Namespace:   "default",
		NodeType:    pkg_model.NodeTypePythonNode,
		ImageTag:    "ghcr.io/acme/marketing-py:12-abc1234",
	}
}

// TestBuildPythonPodSpec_InjectsExactlyTheNormativeEnv pins the boundary
// contract's env table as a closed set. It is asserted exactly, not as a
// subset: every variable execution-controller injects becomes a surface a domain image
// can read, and therefore one we can never remove.
func TestBuildPythonPodSpec_InjectsExactlyTheNormativeEnv(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)
	require.Len(t, spec.Containers, 1)

	assert.Equal(t, map[string]string{
		"NODE_ID":       "analytics.py_probe",
		"TABLE_NAME":    "py_probe",
		"TARGET_SCHEMA": "analytics",
		"TASK_ATTEMPT":  "0",
	}, envMap(spec.Containers[0].Env),
		"the python pod env is exactly the four normative variables")
}

// TestBuildPythonPodSpec_InjectsExactlyFiveVariablesWithAContentHash extends the
// closed set by the one variable a dispatch's content hash adds.
func TestBuildPythonPodSpec_InjectsExactlyFiveVariablesWithAContentHash(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.ContentHash = "sha256:91d4c0"

	spec, err := buildPythonPodSpec(p)
	require.NoError(t, err)

	var names []string
	for _, v := range spec.Containers[0].Env {
		names = append(names, v.Name)
	}
	assert.ElementsMatch(t, []string{"NODE_ID", "TABLE_NAME", "TARGET_SCHEMA", "TASK_ATTEMPT", "CONTENT_HASH"}, names)
}

func TestBuildPythonPodSpec_SetsContentHashFromTheDispatch(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.ContentHash = "sha256:91d4c0"
	spec, err := buildPythonPodSpec(p)
	require.NoError(t, err)
	assert.Equal(t, "sha256:91d4c0", envMap(spec.Containers[0].Env)["CONTENT_HASH"])
}

func TestBuildPythonPodSpec_OmitsContentHashWhenTheDispatchHasNone(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)
	assert.NotContains(t, envMap(spec.Containers[0].Env), "CONTENT_HASH")
}

// TestBuildPythonPodSpec_OmitsDbtEnvNames is the negative half of the contract.
// The harness requires TARGET_SCHEMA and recognizes no fallback, so injecting
// the dbt names would silently misroute a node's output; CONTRACT_DIR and
// APP_ROOT are declared by the image, which owns its own layout.
func TestBuildPythonPodSpec_OmitsDbtEnvNames(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	env := envMap(spec.Containers[0].Env)
	for _, name := range []string{
		"SCHEMA", "DBT_TARGET_SCHEMA", "CONTRACT_DIR", "APP_ROOT",
		"PROJECT_NAME", "JOB_NAME", "TASK_ID", "SCHEDULE_ID", "SCHEDULE_NAME",
	} {
		assert.NotContains(t, env, name, "%s must not be injected into a python pod", name)
	}
}

// TestBuildPythonPodSpec_ImageIsVerbatim verifies the release's image_tag is a
// complete registry reference used as-is — never composed with the project name
// and never prefixed, which is how dbt team images are resolved.
func TestBuildPythonPodSpec_ImageIsVerbatim(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", spec.Containers[0].Image)
}

// TestBuildPythonPodSpec_RunsTheRuntimeHarnessByName verifies the container
// names its command, continuo-runtime run, the harness the whole contract is
// built around, rather than relying on the image's own start command.
func TestBuildPythonPodSpec_RunsTheRuntimeHarnessByName(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, []string{"continuo-runtime", "run"}, spec.Containers[0].Command)
	assert.Nil(t, spec.Containers[0].Args)
}

// TestBuildPythonPodSpec_OmitsDbtPlumbing verifies none of the dbt Job's pod
// plumbing leaks onto a python pod. S3_BUCKET is set deliberately: that is
// exactly what makes the dbt path attach a parse-cache initContainer.
func TestBuildPythonPodSpec_OmitsDbtPlumbing(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	assert.Empty(t, spec.InitContainers, "no parse-cache hydrate initContainer")
	assert.Empty(t, spec.Volumes)
	assert.Empty(t, spec.Containers[0].VolumeMounts)

	env := envMap(spec.Containers[0].Env)
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL", "AWS_DEFAULT_REGION",
	} {
		assert.NotContains(t, env, name, "%s must not reach a domain image", name)
	}
}

// TestBuildPythonPodSpec_AttachesWarehouseSecret verifies the pod gets its
// warehouse connection from the same operator-owned Secret dbt Jobs attach —
// its engine-native keys are what the image's baked adapter reads.
func TestBuildPythonPodSpec_AttachesWarehouseSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	require.Len(t, spec.Containers[0].EnvFrom, 1)
	require.NotNil(t, spec.Containers[0].EnvFrom[0].SecretRef)
	assert.Equal(t, "warehouse-conn", spec.Containers[0].EnvFrom[0].SecretRef.Name)
}

// TestBuildPythonPodSpec_MissingWarehouseSecretIsPermanent verifies an
// unconfigured Secret fails the node with an actionable reason rather than
// launching a pod that can only error.
func TestBuildPythonPodSpec_MissingWarehouseSecretIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")

	_, err := buildPythonPodSpec(pythonParams())

	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// TestBuildPythonPodSpec_ImageTagValidation verifies an unusable image
// reference is refused permanently. An untagged reference resolves to :latest
// implicitly, which makes the code that actually ran unidentifiable from the
// release that promoted it — refused for python for the same reason it is
// refused for dbt images.
func TestBuildPythonPodSpec_ImageTagValidation(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, tc := range []struct {
		name     string
		imageTag string
		wantErr  bool
	}{
		{"empty", "", true},
		{"untagged", "ghcr.io/acme/marketing-py", true},
		{"registry port only, untagged", "registry.local:5000/marketing-py", true},
		{"tagged", "ghcr.io/acme/marketing-py:12-abc1234", false},
		{"tagged with registry port", "registry.local:5000/marketing-py:v1", false},
		{"digest", "ghcr.io/acme/marketing-py@" + digest, false},
		{"bare name with tag (side-loaded)", "continuo-e2e-py-probe:latest", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pythonParams()
			p.ImageTag = tc.imageTag

			spec, err := buildPythonPodSpec(p)

			if tc.wantErr {
				require.Error(t, err)
				assert.ErrorIs(t, err, pkgevents.ErrPermanent)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.imageTag, spec.Containers[0].Image)
		})
	}
}

// TestBuildPythonPodSpec_Operations verifies the allowlist. build dispatches
// identically to run — a python node declares no tests, so build's test half is
// vacuous, exactly as `dbt build` on a testless model is `dbt run`. Anything
// else is refused rather than silently treated as a materialization.
func TestBuildPythonPodSpec_Operations(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	runSpec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	buildParams := pythonParams()
	buildParams.Operation = pkg_model.OperationBuild
	buildSpec, err := buildPythonPodSpec(buildParams)
	require.NoError(t, err)
	assert.Equal(t, runSpec, buildSpec, "build must dispatch identically to run")

	for _, op := range []pkg_model.Operation{pkg_model.OperationTest, pkg_model.Operation("snapshot")} {
		testParams := pythonParams()
		testParams.Operation = op
		_, err := buildPythonPodSpec(testParams)
		require.Error(t, err, "operation %q must be refused", op)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	}
}

// TestBuildPythonPodSpec_SecurityContext verifies the domain image is hardened
// like a team dbt image and NOT forced to a fixed uid: the user is the one the
// image names (the runtime base declares USER 65532:65532), which runAsNonRoot
// requires to be a number other than 0.
func TestBuildPythonPodSpec_SecurityContext(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	sc := spec.Containers[0].SecurityContext
	require.NotNil(t, sc)
	require.NotNil(t, sc.AllowPrivilegeEscalation)
	assert.False(t, *sc.AllowPrivilegeEscalation)
	assert.Nil(t, sc.RunAsUser, "the domain image chooses its own user")

	assert.Equal(t, corev1.RestartPolicyNever, spec.RestartPolicy)
	require.NotNil(t, spec.SecurityContext)
	require.NotNil(t, spec.SecurityContext.SeccompProfile)
	assert.Equal(t, corev1.SeccompProfileTypeRuntimeDefault, spec.SecurityContext.SeccompProfile.Type)
}

// csvParams returns JobParams for a python-csv run task.
func csvParams() JobParams {
	p := pythonParams()
	p.NodeType = pkg_model.NodeTypePythonCsv
	return p
}

// TestBuildPythonPodSpec_CsvGetsS3Credentials verifies a python-csv pod carries
// the S3 endpoint and region as values and the access key pair as references
// to the Job Secret — the csv harness fetches its own source and needs real
// credentials, and a pod spec never holds them as values.
func TestBuildPythonPodSpec_CsvGetsS3Credentials(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "csv-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "csv-secret-key")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "")
	t.Setenv("JOB_S3_SECRET_ACCESS_KEY_KEY", "")

	spec, err := buildPythonPodSpec(csvParams())
	require.NoError(t, err)

	env := envMap(spec.Containers[0].Env)
	assert.Equal(t, "http://minio:9000", env["S3_ENDPOINT_URL"])
	assert.Equal(t, "us-east-2", env["AWS_DEFAULT_REGION"])
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
		e, ok := envVarByName(spec.Containers[0], name)
		require.True(t, ok, name)
		assert.Empty(t, e.Value, name)
		require.NotNil(t, e.ValueFrom, name)
		assert.Equal(t, "continuo-job-s3", e.ValueFrom.SecretKeyRef.Name, name)
		assert.Equal(t, name, e.ValueFrom.SecretKeyRef.Key, name)
	}
}

// TestBuildPythonPodSpec_ModelStillGetsNoS3Credentials pins the negative half
// of the csv exception: a python-node pod must never carry S3 credentials,
// since its contract files travel inside the image itself.
func TestBuildPythonPodSpec_ModelStillGetsNoS3Credentials(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "csv-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "csv-secret-key")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")

	spec, err := buildPythonPodSpec(pythonParams())
	require.NoError(t, err)

	env := envMap(spec.Containers[0].Env)
	for _, name := range []string{
		"S3_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION",
	} {
		assert.NotContains(t, env, name, "%s must not reach a python-node pod", name)
	}
}

// TestCreateQueryJob_PythonNode_UsesPythonPodSpec verifies the dispatch branch
// reaches the Kubernetes API: the created Job carries the shared production
// labels (so the Job watch observes it), plus the runtime label, and its pod is
// the python one.
func TestCreateQueryJob_PythonNode_UsesPythonPodSpec(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	client := newValidationTestClient()

	require.NoError(t, client.CreateQueryJob(context.Background(), pythonParams()))

	job := fetchJob(t, client, "default", "run-py-probe")
	assert.Equal(t, "dbt-job", job.Labels["app"],
		"the execution-controller job selector drives the concurrency cap and must not change")
	assert.Equal(t, "python", job.Labels["runtime"])
	assert.NotContains(t, job.Labels, "mode", "a production run Job carries no mode label")
	for k, v := range job.Labels {
		assert.Empty(t, validation.IsValidLabelValue(v), "label %s=%q must be a valid label value", k, v)
	}

	podSpec := job.Spec.Template.Spec
	require.Len(t, podSpec.Containers, 1)
	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", podSpec.Containers[0].Image)
	assert.Equal(t, "analytics.py_probe", envByName(podSpec, "NODE_ID"))
	assert.Empty(t, podSpec.InitContainers)
}

// TestCreateQueryJob_PythonCsv_UsesPythonPodSpec verifies python-csv nodes take
// the same python pod dispatch as python-node (both are IsPython), carry the
// runtime=python label, and additionally get S3 credentials on the container.
func TestCreateQueryJob_PythonCsv_UsesPythonPodSpec(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")
	client := newValidationTestClient()

	params := csvParams()
	params.JobName = "run-csv-probe"
	require.NoError(t, client.CreateQueryJob(context.Background(), params))

	job := fetchJob(t, client, "default", "run-csv-probe")
	assert.Equal(t, "dbt-job", job.Labels["app"],
		"the execution-controller job selector drives the concurrency cap and must not change")
	assert.Equal(t, "python", job.Labels["runtime"])
	assert.NotContains(t, job.Labels, "mode", "a production run Job carries no mode label")

	podSpec := job.Spec.Template.Spec
	require.Len(t, podSpec.Containers, 1)
	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", podSpec.Containers[0].Image)
	assert.Equal(t, "analytics.py_probe", envByName(podSpec, "NODE_ID"))
	assert.Empty(t, podSpec.InitContainers)

	assertS3KeyFromJobSecret(t, podSpec.Containers[0], "AWS_ACCESS_KEY_ID")
}

// TestCreateQueryJob_PythonNode_IsIdempotent verifies a redelivered command
// does not duplicate the Job.
func TestCreateQueryJob_PythonNode_IsIdempotent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	client := newValidationTestClient()

	require.NoError(t, client.CreateQueryJob(context.Background(), pythonParams()))
	require.NoError(t, client.CreateQueryJob(context.Background(), pythonParams()))
}

// TestPythonKindEnv_CoversEveryPythonNodeType pins that a new python kind
// cannot silently fall through: every python NodeType must have an entry in
// pythonKindEnv, so buildPythonPodSpec can never reach the unknown-kind error
// for a kind the domain already knows about.
func TestPythonKindEnv_CoversEveryPythonNodeType(t *testing.T) {
	for _, nt := range pkg_model.NodeTypes() {
		if !nt.IsPython() {
			continue
		}
		if _, ok := pythonKindEnv[nt]; !ok {
			t.Errorf("python node type %q has no pod env entry in pythonKindEnv", nt)
		}
	}
}

// TestPythonKindEnv_OnlyCsvGetsS3Credentials pins the boundary rule: a
// python-node pod never receives S3 credentials, while a python-csv pod
// receives exactly the S3 credential env.
func TestPythonKindEnv_OnlyCsvGetsS3Credentials(t *testing.T) {
	if got := pythonKindEnv[pkg_model.NodeTypePythonNode](); len(got) != 0 {
		t.Errorf("python-node pod must not receive S3 credentials, got %v", got)
	}
	if got := pythonKindEnv[pkg_model.NodeTypePythonCsv](); len(got) != len(s3CredEnvVars()) {
		t.Errorf("python-csv pod must receive the S3 credential env, got %v", got)
	}
	if got := pythonKindEnv[pkg_model.NodeTypePythonApi](); len(got) != 0 {
		t.Errorf("python-api pod must not receive S3 credentials, got %v", got)
	}
}

// TestCreateQueryJob_DbtModel_PodSpecUnchanged pins the branch as inert for
// dbt: a dbt run Job's pod spec must equal what buildPodSpec produces directly,
// including the parse-cache initContainer S3_BUCKET triggers.
func TestCreateQueryJob_DbtModel_PodSpecUnchanged(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	client := newValidationTestClient()

	params := pythonParams()
	params.JobName = "run-dbt-orders"
	params.NodeType = pkg_model.NodeTypeDbtModel
	params.ProjectName = "service-1"
	params.TableName = "orders"
	params.ImageTag = "abc123"

	require.NoError(t, client.CreateQueryJob(context.Background(), params))

	argv, err := client.commands.NodeCommand(params.ProjectName, params.Operation, params.NodeType, params.TableName)
	require.NoError(t, err)
	want, err := buildPodSpec(params, argv, client.commands.PartialParsePath(params.ProjectName))
	require.NoError(t, err)

	job := fetchJob(t, client, "default", "run-dbt-orders")
	assert.Equal(t, want, job.Spec.Template.Spec)
	assert.Len(t, job.Spec.Template.Spec.InitContainers, 1,
		"the dbt parse-cache initContainer must still be attached")
	assert.NotContains(t, job.Labels, "runtime", "dbt Jobs carry no runtime label")
}

func apiParams() JobParams {
	p := pythonParams()
	p.NodeType = pkg_model.NodeTypePythonApi
	p.TableName = "fx"
	return p
}

func TestBuildPythonPodSpec_PythonApiWithoutSecretGetsOnlyTheWarehouse(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	spec, err := buildPythonPodSpec(apiParams())
	require.NoError(t, err)
	require.Len(t, spec.Containers[0].EnvFrom, 1)
	assert.Equal(t, "warehouse-conn", spec.Containers[0].EnvFrom[0].SecretRef.Name)
}

func TestBuildPythonPodSpec_PythonApiSecretComesBeforeTheWarehouse(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := apiParams()
	p.SecretRef = "continuo-api-fx"
	spec, err := buildPythonPodSpec(p)
	require.NoError(t, err)
	from := spec.Containers[0].EnvFrom
	require.Len(t, from, 2)
	// Kubernetes takes the LAST envFrom source on a duplicate key, so the
	// warehouse Secret must come last to win over an API Secret's keys.
	assert.Equal(t, "continuo-api-fx", from[0].SecretRef.Name)
	assert.Equal(t, "warehouse-conn", from[1].SecretRef.Name)
	assert.Nil(t, from[0].SecretRef.Optional, "a missing API Secret must fail the pod start, not be skipped")
	env := envMap(spec.Containers[0].Env)
	assert.Equal(t, "analytics.fx", env["NODE_ID"], "explicit env still set")
}

func TestBuildPythonPodSpec_SecretRefOnAnotherKindIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.SecretRef = "continuo-api-fx"
	_, err := buildPythonPodSpec(p)
	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

func TestBuildPythonPodSpec_InvalidSecretRefIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	for _, ref := range []string{"continuo-app-credentials", "warehouse-conn", "continuo-api-FX"} {
		p := apiParams()
		p.SecretRef = ref
		_, err := buildPythonPodSpec(p)
		require.Error(t, err, ref)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, ref)
	}
}

func TestCreateQueryJob_PythonApi_AttachesTheSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	client := newValidationTestClient()
	p := apiParams()
	p.SecretRef = "continuo-api-fx"

	require.NoError(t, client.CreateQueryJob(context.Background(), p))

	job := fetchJob(t, client, "default", "run-py-probe")
	from := job.Spec.Template.Spec.Containers[0].EnvFrom
	require.Len(t, from, 2)
	assert.Equal(t, "continuo-api-fx", from[0].SecretRef.Name)
}
