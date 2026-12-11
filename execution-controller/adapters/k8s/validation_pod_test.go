package k8s

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes/fake"
)

// TestMain defaults VALIDATION_IMAGE and VALIDATION_WAREHOUSE_SECRET for the whole
// package: validation pods now require both (the engine image is the SRE's choice, the
// warehouse Secret is operator-owned), so success-path tests need not set them
// individually. Tests exercising the missing-image / missing-secret paths override
// them with t.Setenv. It also makes programDir, the folder builtProgram builds
// continuo-dbt into, and removes it once the tests end.
func TestMain(m *testing.M) {
	os.Setenv("VALIDATION_IMAGE", "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0")
	os.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	dir, err := os.MkdirTemp("", "continuo-dbt-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	programDir = dir
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func newValidationTestClient(objects ...*batchv1.Job) *K8sClient {
	runtimeObjs := make([]runtime.Object, 0, len(objects))
	for _, o := range objects {
		runtimeObjs = append(runtimeObjs, o)
	}
	cs := fake.NewSimpleClientset(runtimeObjs...)
	return NewK8sClientFor(cs, slog.New(slog.NewTextHandler(os.Stderr, nil)), commandcfg.Defaults(), testJobTTL)
}

func fetchJob(t *testing.T, c *K8sClient, namespace, name string) *batchv1.Job {
	t.Helper()
	job, err := c.clientset.BatchV1().Jobs(namespace).Get(context.Background(), name, metav1.GetOptions{})
	require.NoError(t, err)
	return job
}

func validationParams() ValidationJobParams {
	return ValidationJobParams{
		JobName:              "validate-orders-rel123",
		ReleaseID:            "rel123",
		NodeID:               "svc.orders",
		ProjectName:          "service-1",
		SchemaName:           "analytics",
		TableName:            "orders",
		NodeType:             pkg_model.NodeTypeDbtModel,
		ImageTag:             "abc-1714300000",
		CandidateSchema:      "_candidate_rel_123",
		CandidateArtifactURI: "s3://continuo-artifacts/service-1/rel123/compiled/model.service_1.orders.sql",
		CandidateTables:      [][2]string{{"analytics", "stg_orders"}},
		Namespace:            "default",
		// ValidationOp/ProdSchema intentionally empty here -> defaults exercised.
	}
}

func TestBuildValidationPodSpec_BuildsExpectedCommand_DbtSeed(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.NodeType = pkg_model.NodeTypeDbtSeed
	p.TableName = "country_codes"

	job := legJobOf(t, c, validationLeg, p)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t,
		[]string{"continuo-runtime", "validation-op"},
		job.Spec.Template.Spec.Containers[0].Command)
}

func envByName(spec corev1.PodSpec, name string) string {
	for _, e := range spec.Containers[0].Env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// envMap flattens a container's env vars into a name->value map for tests
// that need to assert presence/absence of several keys at once.
func envMap(env []corev1.EnvVar) map[string]string {
	m := make(map[string]string, len(env))
	for _, e := range env {
		m[e.Name] = e.Value
	}
	return m
}

// TestBuildValidationPodSpec_BuildFromColumns_EmptyURIFailsPermanently mirrors
// the build_from_sql empty-URI guard: a build_from_columns node with no
// CandidateArtifactURI can never succeed, so it fails permanently with an
// actionable reason instead of launching a pod that can only error.
func TestBuildValidationPodSpec_BuildFromColumns_EmptyURIFailsPermanently(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/continuo-python-runtime-postgres:test")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	p := ValidationJobParams{JobName: "vj", NodeID: "n1", NodeType: pkg_model.NodeTypePythonNode,
		ValidationOp: string(pkg_model.ValidationOpBuildFromColumns), Namespace: "ns"}
	_, err := validationPodOf(p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "candidate_artifact_uri missing from build_from_columns")
}

// TestBuildValidationPodSpec_CheckBindsRequiresTheArtifact mirrors the
// build_from_sql empty-URI guard: a check_binds node with no CandidateArtifactURI
// can never succeed (there is no SQL to EXPLAIN), so it fails permanently.
func TestBuildValidationPodSpec_CheckBindsRequiresTheArtifact(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpCheckBinds)
	p.CandidateArtifactURI = ""

	_, err := validationPodOf(p)
	require.ErrorIs(t, err, events.ErrPermanent)
}

// TestSanitizeK8sLabel_DbtTestIDIsValid verifies that a dbt test's node id — long
// and dotted — still sanitizes into a valid Kubernetes label value.
func TestSanitizeK8sLabel_DbtTestIDIsValid(t *testing.T) {
	id := "test.service_2.relationships_tbind_customer_id__id__ref_customers_.9f8e7d6c5b4a39281706f5e4d3c2b1a0"
	got := sanitizeK8sLabel(id)
	assert.Empty(t, validation.IsValidLabelValue(got), "sanitized %q is not a valid label value", got)
}

func TestBuildValidationPodSpec_BuildFromProd_SingleContainerNoS3(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	c := newValidationTestClient()
	p := validationParams()
	p.JobName = "validate-orders-rel123-from-prod"
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = "" // build_from_prod nodes have no candidate SQL

	spec := legJobOf(t, c, validationLeg, p).Spec.Template.Spec

	assert.Empty(t, spec.InitContainers, "build_from_prod has no fetch init container")
	assert.Empty(t, volumeNames(spec), "build_from_prod needs no shared emptyDir, only its /tmp")
	require.Len(t, spec.Containers, 1)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envByName(spec, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envByName(spec, "PROD_SCHEMA"))
	assert.Empty(t, envByName(spec, "AWS_SECRET_ACCESS_KEY"), "build_from_prod must not carry S3 creds")
	assert.Empty(t, envByName(spec, "CANDIDATE_SQL_PATH"),
		"build_from_prod has no fetch sidecar/emptyDir, so it must not carry CANDIDATE_SQL_PATH")
}

// execution-controller bakes in no engine: with VALIDATION_IMAGE unset the node fails
// permanently rather than silently defaulting to one engine. The SRE sets
// VALIDATION_IMAGE (Helm/compose) to the chosen engine's runner image.
func TestBuildValidationPodSpec_MissingImageErrors(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "")
	c := newValidationTestClient()
	p := validationParams()

	err := legErr(c, validationLeg, p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "VALIDATION_IMAGE not configured")
}

// The validation container gets its warehouse credentials from the operator-owned
// Secret named by VALIDATION_WAREHOUSE_SECRET (envFrom), never inline DBT_POSTGRES_*.
func TestBuildValidationPodSpec_AttachesWarehouseSecretEnvFrom(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	c := newValidationTestClient()
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = ""

	main := legJobOf(t, c, validationLeg, p).Spec.Template.Spec.Containers[0]

	require.Len(t, main.EnvFrom, 1)
	require.NotNil(t, main.EnvFrom[0].SecretRef)
	assert.Equal(t, "continuo-warehouse-validation", main.EnvFrom[0].SecretRef.Name)
	for _, e := range main.Env {
		assert.NotContains(t, e.Name, "DBT_POSTGRES_",
			"warehouse creds must come from the Secret, not inline env")
	}
}

// Without VALIDATION_WAREHOUSE_SECRET configured, validation cannot connect to the
// warehouse, so the node fails permanently with an actionable reason.
func TestBuildValidationPodSpec_MissingWarehouseSecretErrors(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")
	c := newValidationTestClient()
	p := validationParams()

	err := legErr(c, validationLeg, p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "warehouse secret")
}

// An explicit VALIDATION_IMAGE override is used verbatim (no prefixing).
func TestBuildValidationPodSpec_VALIDATION_IMAGE_OverrideUsedVerbatim(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/acme/continuo-validator:v3")
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := newValidationTestClient()
	p := validationParams()

	job := legJobOf(t, c, validationLeg, p)
	assert.Equal(t, "ghcr.io/acme/continuo-validator:v3", job.Spec.Template.Spec.Containers[0].Image)
}

// VALIDATION_OP defaults to build_from_sql when unset; PROD_SCHEMA is forwarded
// from params. Plan 3 will set these per node.
func TestBuildValidationPodSpec_SetsValidationOpAndProdSchema(t *testing.T) {
	c := newValidationTestClient()

	// default op when params leave it empty
	p := validationParams()
	job := legJobOf(t, c, validationLeg, p)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), envByName(job.Spec.Template.Spec, "VALIDATION_OP"))

	// explicit build_from_prod op + prod schema forwarded; build_from_prod nodes have no candidate SQL.
	p2 := validationParams()
	p2.JobName = "validate-orders-rel123-from-prod"
	p2.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p2.ProdSchema = "analytics"
	p2.CandidateArtifactURI = ""
	job2 := legJobOf(t, c, validationLeg, p2)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envByName(job2.Spec.Template.Spec, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envByName(job2.Spec.Template.Spec, "PROD_SCHEMA"))
}

// TestBuildValidationPodSpec_BuildFromSql_EmptyCandidateURIErrors verifies that a
// build_from_sql validation job with no CandidateArtifactURI fails with a permanent
// error at job-build time rather than producing a pod that fails at runtime.
func TestBuildValidationPodSpec_BuildFromSql_EmptyCandidateURIErrors(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.CandidateArtifactURI = "" // omit the required URI

	err := legErr(c, validationLeg, p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
}

// TestBuildValidationPodSpec_UnknownOpErrors verifies that an unrecognised
// ValidationOp returns a permanent error rather than silently falling through
// to a default pod shape. A future op must be explicitly named; unknown ops are
// treated as permanent failures so the release is not silently misvalidated.
func TestBuildValidationPodSpec_UnknownOpErrors(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.ValidationOp = "bogus_op"

	err := legErr(c, validationLeg, p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
}

func mountAt(c corev1.Container, path string) (corev1.VolumeMount, bool) {
	for _, m := range c.VolumeMounts {
		if m.MountPath == path {
			return m, true
		}
	}
	return corev1.VolumeMount{}, false
}

// A dbt node's validation runs the node's compiled SQL as dbt wrote it. The
// worker stages the file, the plan's one required input, in the candidate
// folder, named by the stamp name the worker stamped it under when the
// release's compile staged it out; the runtime container reads it there, read-only, with the
// table list it points at the candidate schema, and holds no storage keys.
func TestBuildValidationPodSpec_StagesTheNodesCompiledSQLForTheRuntime(t *testing.T) {
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	for _, op := range []pkg_model.ValidationOp{pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds} {
		p := validationParams()
		p.ValidationOp = string(op)

		plan, err := buildValidationPodSpec(p)
		require.NoError(t, err, op)

		assert.Empty(t, plan.spec.InitContainers, "the worker's stage-in step stages the file, not a container of the recipe")
		assert.Equal(t, []recipe.File{{ID: "candidate", Scratch: "candidate", Name: "compiled.sql",
			StampName: recipe.StampName{Release: "rel123", Path: "service-1/compiled/model.service_1.orders.sql"}}}, plan.inputs,
			"%s: the worker serves the file once it matches the stamp it made of it as the release's compile staged it out", op)
		assert.Equal(t, p.CandidateArtifactURI, plan.files["candidate"].Location, op)

		main := containerNamed(t, plan.spec, "dbt-job")
		assert.Equal(t, "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0", main.Image, op)
		env := envMap(main.Env)
		assert.Equal(t, "/candidate/compiled.sql", env["CANDIDATE_SQL_PATH"], op)
		assert.JSONEq(t, `[["analytics","stg_orders"]]`, env["CANDIDATE_TABLES"], op)
		for _, gone := range []string{"CANDIDATE_SQL_URI", "CANDIDATE_SPEC_PATH", "S3_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
			assert.NotContains(t, env, gone, op)
		}
		read, ok := mountAt(main, "/candidate")
		require.True(t, ok, op)
		assert.True(t, read.ReadOnly, op)
		assert.Equal(t, "candidate", read.Name, op)
	}
}

// A node whose upstreams have no table in the candidate schema still gets the
// list: an empty one, which the runtime requires.
func TestBuildValidationPodSpec_GivesAnEmptyTableList(t *testing.T) {
	p := validationParams()
	p.CandidateTables = nil

	spec, err := validationPodOf(p)
	require.NoError(t, err)

	assert.Equal(t, "[]", envMap(containerNamed(t, spec, "dbt-job").Env)["CANDIDATE_TABLES"])
}

// A Python node's validation reads its spec from the candidate folder too,
// which the worker stages. Only a python-csv node's runtime container keeps
// storage keys, by Secret and key, after every plain value: it reads its CSV
// file's header.
func TestBuildValidationPodSpec_StagesAPythonNodesSpec(t *testing.T) {
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	for _, tc := range []struct {
		nodeType pkg_model.NodeType
		keys     bool
	}{
		{pkg_model.NodeTypePythonNode, false},
		{pkg_model.NodeTypePythonApi, false},
		{pkg_model.NodeTypePythonCsv, true},
	} {
		p := validationParams()
		p.NodeType = tc.nodeType
		p.ValidationOp = string(pkg_model.ValidationOpBuildFromColumns)
		p.CandidateArtifactURI = "s3://b/candidate-sql/r1/candidate_e2e_schema.py_probe.json"

		plan, err := buildValidationPodSpec(p)
		require.NoError(t, err, tc.nodeType)

		assert.Equal(t, []recipe.File{{ID: "candidate", Scratch: "candidate", Name: "spec.json"}}, plan.inputs, tc.nodeType)
		assert.Equal(t, p.CandidateArtifactURI, plan.files["candidate"].Location, tc.nodeType)

		main := containerNamed(t, plan.spec, "dbt-job")
		env := envMap(main.Env)
		assert.Equal(t, "/candidate/spec.json", env["CANDIDATE_SPEC_PATH"], tc.nodeType)
		assert.JSONEq(t, `[["analytics","stg_orders"]]`, env["CANDIDATE_TABLES"], tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SPEC_URI", tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SQL_PATH", tc.nodeType)
		_, hasKey := envVarByName(main, "AWS_ACCESS_KEY_ID")
		assert.Equal(t, tc.keys, hasKey, tc.nodeType)
		_, err = recipeFromPodSpec(plan.spec)
		assert.NoError(t, err, "%s: a recipe holds the keys after every plain value", tc.nodeType)
	}
}

// A build from production reads no file: it has no init container.
func TestBuildValidationPodSpec_BuildFromProdStagesNothing(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"

	spec, err := validationPodOf(p)
	require.NoError(t, err)

	assert.Empty(t, spec.InitContainers)
	assert.NotContains(t, envMap(spec.Containers[0].Env), "CANDIDATE_TABLES")
}

// A dbt node whose release's topology names no compiled SQL (a release a
// topology-controller without the manifest ids parsed) can never be validated:
// it fails permanently with a message that says to submit the release again.
func TestBuildValidationPodSpec_ADbtNodeWithNoCompiledSQLSaysToSubmitTheReleaseAgain(t *testing.T) {
	for _, op := range []pkg_model.ValidationOp{pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds} {
		p := validationParams()
		p.ValidationOp = string(op)
		p.CandidateArtifactURI = ""

		_, err := validationPodOf(p)

		require.ErrorIs(t, err, events.ErrPermanent, op)
		assert.Contains(t, err.Error(), "submit the release again", op)
	}
}
