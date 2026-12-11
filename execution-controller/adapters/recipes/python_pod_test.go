package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pythonParams returns the params of a python-node run task.
func pythonParams() taskParams {
	return taskParams{
		JobName:     "run-py-probe",
		TaskID:      "task-1",
		RunID:       "sched-1",
		ProjectName: "svc-py",
		SchemaName:  "analytics",
		TableName:   "py_probe",
		NodeType:    pkg_model.NodeTypePythonNode,
		ImageTag:    "ghcr.io/acme/marketing-py:12-abc1234",
	}
}

// TestPythonTaskPod_InjectsExactlyTheNormativeEnv pins the boundary
// contract's env table as a closed set. It is asserted exactly, not as a
// subset: every variable execution-controller injects becomes a surface a domain image
// can read, and therefore one we can never remove.
func TestPythonTaskPod_InjectsExactlyTheNormativeEnv(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, map[string]string{
		"NODE_ID":       "analytics.py_probe",
		"TABLE_NAME":    "py_probe",
		"TARGET_SCHEMA": "analytics",
		"TASK_ATTEMPT":  "0",
	}, envMap(spec.Main().Env),
		"the python pod env is exactly the four normative variables")
}

// TestPythonTaskPod_InjectsExactlyFiveVariablesWithAContentHash extends the
// closed set by the one variable a dispatch's content hash adds.
func TestPythonTaskPod_InjectsExactlyFiveVariablesWithAContentHash(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.ContentHash = "sha256:91d4c0"

	spec, err := pythonTaskRecipe(p)
	require.NoError(t, err)

	var names []string
	for _, v := range spec.Main().Env {
		names = append(names, v.Name)
	}
	assert.ElementsMatch(t, []string{"NODE_ID", "TABLE_NAME", "TARGET_SCHEMA", "TASK_ATTEMPT", "CONTENT_HASH"}, names)
}

func TestPythonTaskPod_SetsContentHashFromTheDispatch(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.ContentHash = "sha256:91d4c0"
	spec, err := pythonTaskRecipe(p)
	require.NoError(t, err)
	assert.Equal(t, "sha256:91d4c0", envMap(spec.Main().Env)["CONTENT_HASH"])
}

func TestPythonTaskPod_OmitsContentHashWhenTheDispatchHasNone(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)
	assert.NotContains(t, envMap(spec.Main().Env), "CONTENT_HASH")
}

// TestPythonTaskPod_OmitsDbtEnvNames is the negative half of the contract.
// The harness requires TARGET_SCHEMA and recognizes no fallback, so injecting
// the dbt names would silently misroute a node's output; CONTRACT_DIR and
// APP_ROOT are declared by the image, which owns its own layout.
func TestPythonTaskPod_OmitsDbtEnvNames(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	env := envMap(spec.Main().Env)
	for _, name := range []string{
		"SCHEMA", "DBT_TARGET_SCHEMA", "CONTRACT_DIR", "APP_ROOT",
		"PROJECT_NAME", "JOB_NAME", "TASK_ID", "SCHEDULE_ID", "SCHEDULE_NAME",
	} {
		assert.NotContains(t, env, name, "%s must not be injected into a python pod", name)
	}
}

// TestPythonTaskPod_ImageIsVerbatim verifies the release's image_tag is a
// complete registry reference used as-is — never composed with the project name
// and never prefixed, which is how dbt team images are resolved.
func TestPythonTaskPod_ImageIsVerbatim(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", spec.Main().Image)
}

// TestPythonTaskPod_RunsTheRuntimeHarnessByName verifies the container
// names its command, continuo-runtime run, the harness the whole contract is
// built around, rather than relying on the image's own start command.
func TestPythonTaskPod_RunsTheRuntimeHarnessByName(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, []string{"continuo-runtime", "run"}, spec.Main().Command)
}

// TestPythonTaskPod_OmitsDbtPlumbing verifies none of the dbt Job's plumbing
// leaks onto a python pod. S3_BUCKET is set deliberately: that is exactly what
// makes a dbt task's recipe name a parse cache.
func TestPythonTaskPod_OmitsDbtPlumbing(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("AWS_ACCESS_KEY_ID", "key")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, []string{"python-job"}, containerNames(spec.Containers), "no init container")
	assert.Empty(t, spec.Scratch)
	assert.Empty(t, spec.Main().Mounts)

	env := envMap(spec.Main().Env)
	for _, name := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL", "AWS_DEFAULT_REGION",
	} {
		assert.NotContains(t, env, name, "%s must not reach a domain image", name)
	}
}

// TestPythonTaskPod_AttachesWarehouseSecret verifies the pod gets its
// warehouse connection from the same operator-owned Secret dbt Jobs attach —
// its engine-native keys are what the image's baked adapter reads.
func TestPythonTaskPod_AttachesWarehouseSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, []string{"warehouse-conn"}, spec.Main().Secrets)
}

// TestPythonTaskPod_MissingWarehouseSecretIsPermanent verifies an
// unconfigured Secret fails the node with an actionable reason rather than
// launching a pod that can only error.
func TestPythonTaskPod_MissingWarehouseSecretIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")

	_, err := pythonTaskRecipe(pythonParams())

	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// TestPythonTaskPod_ImageTagValidation verifies an unusable image
// reference is refused permanently. An untagged reference resolves to :latest
// implicitly, which makes the code that actually ran unidentifiable from the
// release that promoted it — refused for python for the same reason it is
// refused for dbt images.
func TestPythonTaskPod_ImageTagValidation(t *testing.T) {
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

			spec, err := pythonTaskRecipe(p)

			if tc.wantErr {
				require.Error(t, err)
				assert.ErrorIs(t, err, pkgevents.ErrPermanent)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.imageTag, spec.Main().Image)
		})
	}
}

// TestPythonTaskPod_Operations verifies the allowlist. build dispatches
// identically to run — a python node declares no tests, so build's test half is
// vacuous, exactly as `dbt build` on a testless model is `dbt run`. Anything
// else is refused rather than silently treated as a materialization.
func TestPythonTaskPod_Operations(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	runSpec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	buildParams := pythonParams()
	buildParams.Operation = pkg_model.OperationBuild
	buildSpec, err := pythonTaskRecipe(buildParams)
	require.NoError(t, err)
	assert.Equal(t, runSpec, buildSpec, "build must dispatch identically to run")

	for _, op := range []pkg_model.Operation{pkg_model.OperationTest, pkg_model.Operation("snapshot")} {
		testParams := pythonParams()
		testParams.Operation = op
		_, err := pythonTaskRecipe(testParams)
		require.Error(t, err, "operation %q must be refused", op)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	}
}

// TestPythonTaskPod_Profile verifies the domain image runs as the base
// profile with a writable root filesystem: hardened like a team dbt image and
// NOT forced to a fixed uid, the user is the one the image names (the runtime
// base declares USER 65532:65532), which must be a number other than 0.
func TestPythonTaskPod_Profile(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	assert.Equal(t, recipe.ProfileBaseWritableRoot, spec.Main().Profile)
}

// csvParams returns the params of a python-csv run task.
func csvParams() taskParams {
	p := pythonParams()
	p.NodeType = pkg_model.NodeTypePythonCsv
	return p
}

// TestPythonTaskPod_CsvGetsS3Credentials verifies a python-csv pod carries
// the S3 endpoint and region as values and the access key pair as keys of the
// Job Secret — the csv harness fetches its own source and needs real
// credentials, and a recipe never holds them as values.
func TestPythonTaskPod_CsvGetsS3Credentials(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "csv-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "csv-secret-key")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "")
	t.Setenv("JOB_S3_SECRET_ACCESS_KEY_KEY", "")

	spec, err := pythonTaskRecipe(csvParams())
	require.NoError(t, err)

	env := envMap(spec.Main().Env)
	assert.Equal(t, "http://minio:9000", env["S3_ENDPOINT_URL"])
	assert.Equal(t, "us-east-2", env["AWS_DEFAULT_REGION"])
	for _, name := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
		assert.NotContains(t, env, name, "a key is never a plain value")
		k, ok := secretKeyFor(spec.Main(), name)
		require.True(t, ok, name)
		assert.Equal(t, recipe.SecretKey{Env: name, Secret: "continuo-job-s3", Key: name}, k, name) //nolint:gosec // G101: names of a Secret and its key, not a value
	}
}

// TestPythonTaskPod_ModelStillGetsNoS3Credentials pins the negative half
// of the csv exception: a python-node pod must never carry S3 credentials,
// since its contract files travel inside the image itself.
func TestPythonTaskPod_ModelStillGetsNoS3Credentials(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_ACCESS_KEY_ID", "csv-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "csv-secret-key")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")

	spec, err := pythonTaskRecipe(pythonParams())
	require.NoError(t, err)

	env := envMap(spec.Main().Env)
	for _, name := range []string{
		"S3_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_DEFAULT_REGION",
	} {
		assert.NotContains(t, env, name, "%s must not reach a python-node pod", name)
	}
	assert.Empty(t, spec.Main().SecretKeys)
}

// pythonSpec is the dispatch of pythonParams' run, of a node of nodeType.
func pythonSpec(nodeType pkg_model.NodeType) deploy.JobSpec {
	p := pythonParams()
	return deploy.JobSpec{JobName: p.JobName, TaskID: p.TaskID, RunID: p.RunID, ProjectName: p.ProjectName,
		SchemaName: p.SchemaName, TableName: p.TableName, NodeType: string(nodeType), ImageTag: p.ImageTag,
		TimeoutSeconds: 3600}
}

// A python-node task's recipe carries the labels every task's Job carries,
// app=dbt-job among them, plus the runtime label, and its pod is the python
// one.
func TestTaskRecipe_PythonNode_UsesThePythonPod(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	plan, err := testBuilder().TaskRecipe(pythonSpec(pkg_model.NodeTypePythonNode))
	require.NoError(t, err)

	r := plan.Recipe
	assert.Equal(t, "dbt-job", r.Job.Labels["app"], "the chart's NetworkPolicy lets app=dbt-job pods reach the warehouse")
	assert.Equal(t, "python", r.Job.Labels["runtime"])
	assert.NotContains(t, r.Job.Labels, "mode", "a production run Job carries no mode label")
	assertLabelsAreKubernetesLabels(t, r.Job.Labels, "python-node")
	assert.Equal(t, []string{"python-job"}, containerNames(r.Containers), "no init container")
	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", r.Main().Image)
	assert.Equal(t, "analytics.py_probe", envOf(r.Main(), "NODE_ID"))
}

// A python-csv task takes the same python pod as a python-node (both are
// IsPython), carries the runtime=python label, and additionally gets the
// storage keys, by Secret and key.
func TestTaskRecipe_PythonCsv_UsesThePythonPod(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	t.Setenv("JOB_S3_ACCESS_KEY_ID_KEY", "")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-2")

	plan, err := testBuilder().TaskRecipe(pythonSpec(pkg_model.NodeTypePythonCsv))
	require.NoError(t, err)

	r := plan.Recipe
	assert.Equal(t, "dbt-job", r.Job.Labels["app"])
	assert.Equal(t, "python", r.Job.Labels["runtime"])
	assert.NotContains(t, r.Job.Labels, "mode", "a production run Job carries no mode label")
	assert.Equal(t, []string{"python-job"}, containerNames(r.Containers), "no init container")
	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", r.Main().Image)
	assert.Equal(t, "analytics.py_probe", envOf(r.Main(), "NODE_ID"))
	k, ok := secretKeyFor(r.Main(), "AWS_ACCESS_KEY_ID")
	require.True(t, ok)
	assert.Equal(t, recipe.SecretKey{Env: "AWS_ACCESS_KEY_ID", Secret: "continuo-job-s3", Key: "AWS_ACCESS_KEY_ID"}, k) //nolint:gosec // G101: names of a Secret and its key, not a value
}

// TestPythonKindEnv_CoversEveryPythonNodeType pins that a new python kind
// cannot silently fall through: every python NodeType must have an entry in
// pythonKindEnv, so pythonTaskPod can never reach the unknown-kind error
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
// python-node container never receives storage keys, while a python-csv
// container receives exactly the storage environment.
func TestPythonKindEnv_OnlyCsvGetsS3Credentials(t *testing.T) {
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	var storage recipe.Container
	withStorageKeys(&storage)
	for nodeType, want := range map[pkg_model.NodeType]recipe.Container{
		pkg_model.NodeTypePythonNode: {},
		pkg_model.NodeTypePythonCsv:  storage,
		pkg_model.NodeTypePythonApi:  {},
	} {
		var got recipe.Container
		pythonKindEnv[nodeType](&got)
		assert.Equal(t, want, got, nodeType)
	}
}

// A dbt model's task takes the dbt pod: its recipe holds the pod dbtTaskPod
// lays out for the project's command, and no runtime label.
func TestTaskRecipe_DbtModel_UsesTheDbtPod(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	spec := pythonSpec(pkg_model.NodeTypeDbtModel)
	spec.JobName, spec.ProjectName, spec.TableName, spec.ImageTag = "run-dbt-orders", "service-1", "orders", "abc123"

	b := testBuilder()
	plan, err := b.TaskRecipe(spec)
	require.NoError(t, err)

	params := taskParamsOf(spec, pkg_model.NodeTypeDbtModel)
	argv, err := b.commands.NodeCommand(params.ProjectName, params.Operation, params.NodeType, params.TableName)
	require.NoError(t, err)
	want, err := dbtTaskRecipe(params, argv, b.commands.PartialParsePath(params.ProjectName))
	require.NoError(t, err)
	assert.Equal(t, want.Containers, plan.Recipe.Containers)
	assert.Equal(t, want.Scratch, plan.Recipe.Scratch)
	assert.NotContains(t, plan.Recipe.Job.Labels, "runtime", "dbt Jobs carry no runtime label")
}

func apiParams() taskParams {
	p := pythonParams()
	p.NodeType = pkg_model.NodeTypePythonApi
	p.TableName = "fx"
	return p
}

func TestPythonTaskPod_PythonApiWithoutSecretGetsOnlyTheWarehouse(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	spec, err := pythonTaskRecipe(apiParams())
	require.NoError(t, err)
	assert.Equal(t, []string{"warehouse-conn"}, spec.Main().Secrets)
}

func TestPythonTaskPod_PythonApiSecretComesBeforeTheWarehouse(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := apiParams()
	p.SecretRef = "continuo-api-fx"
	spec, err := pythonTaskRecipe(p)
	require.NoError(t, err)
	// Kubernetes takes the LAST Secret on a duplicate key, so the warehouse
	// Secret must come last to win over an API Secret's keys.
	assert.Equal(t, []string{"continuo-api-fx", "warehouse-conn"}, spec.Main().Secrets)
	env := envMap(spec.Main().Env)
	assert.Equal(t, "analytics.fx", env["NODE_ID"], "explicit env still set")
}

func TestPythonTaskPod_SecretRefOnAnotherKindIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	p := pythonParams()
	p.SecretRef = "continuo-api-fx"
	_, err := pythonTaskRecipe(p)
	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
}

func TestPythonTaskPod_InvalidSecretRefIsPermanent(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	for _, ref := range []string{"continuo-app-credentials", "warehouse-conn", "continuo-api-FX"} {
		p := apiParams()
		p.SecretRef = ref
		_, err := pythonTaskRecipe(p)
		require.Error(t, err, ref)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, ref)
	}
}

func TestTaskRecipe_PythonApi_GetsItsSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	spec := pythonSpec(pkg_model.NodeTypePythonApi)
	spec.SecretRef = "continuo-api-fx"

	plan, err := testBuilder().TaskRecipe(spec)
	require.NoError(t, err)

	assert.Equal(t, []string{"continuo-api-fx", "warehouse-conn"}, plan.Recipe.Main().Secrets)
}
