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

// TestCreateValidationJob_SetsTTLSecondsAfterFinished verifies that a
// mode=validation Job carries the client's finished-Job TTL as its
// TTLSecondsAfterFinished, so Kubernetes deletes it (and its pod) that long
// after it finishes instead of leaving finished release-validation pods around.
func TestCreateValidationJob_SetsTTLSecondsAfterFinished(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	c := newValidationTestClient()
	p := validationParams()

	require.NoError(t, c.CreateValidationJob(context.Background(), p))
	job := fetchJob(t, c, p.Namespace, p.JobName)
	require.NotNil(t, job.Spec.TTLSecondsAfterFinished, "job must set TTLSecondsAfterFinished")
	assert.Equal(t, testJobTTLSeconds, *job.Spec.TTLSecondsAfterFinished)
}

func TestCreateValidationJob_BuildsExpectedCommand_DbtSeed(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.NodeType = pkg_model.NodeTypeDbtSeed
	p.TableName = "country_codes"

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	job := fetchJob(t, c, p.Namespace, p.JobName)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t,
		[]string{"continuo-runtime", "validation-op"},
		job.Spec.Template.Spec.Containers[0].Command)
}

func TestCreateValidationJob_LabelsCarryModeReleaseNodeIDs(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	job := fetchJob(t, c, p.Namespace, p.JobName)
	want := map[string]string{
		"app":          "dbt-job",
		"mode":         "validation",
		"release-id":   "rel123",
		"node-id":      "svc.orders",
		"project_name": "service-1",
		"schema_name":  "analytics",
		"table_name":   "orders",
	}
	assert.Equal(t, want, job.Labels)
	assert.Equal(t, want, job.Spec.Template.Labels)

	// Raw identity is also stamped as annotations (the exact values, which
	// sanitized labels cannot always carry). Here the values are charset-clean
	// and short, so labels and annotations agree.
	wantAnnotations := map[string]string{
		annotationReleaseID: "rel123",
		annotationNodeID:    "svc.orders",
	}
	assert.Equal(t, wantAnnotations, job.Annotations)
	assert.Equal(t, wantAnnotations, job.Spec.Template.Annotations)

	require.NotNil(t, job.Spec.BackoffLimit)
	assert.Equal(t, int32(0), *job.Spec.BackoffLimit)
	assert.Equal(t, corev1.RestartPolicyNever, job.Spec.Template.Spec.RestartPolicy)
}

// TestCreateValidationJob_AnnotationsCarryRawIDsWhenLabelWouldSanitize verifies
// the I2 fix: a release/node id that sanitizeK8sLabel would alter (out-of-charset
// chars and >63 chars) is preserved verbatim in the Job annotations even though
// the label is sanitized — so the round-trip into the outcome lookup is lossless.
func TestCreateValidationJob_AnnotationsCarryRawIDsWhenLabelWouldSanitize(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	rawNodeID := "service-1.analytics.my_model:with/colon+" + repeatStr("x", 60) // out-of-charset AND >63 chars
	rawReleaseID := "release/2026-05-29T12:00:00+00:00"
	p.NodeID = rawNodeID
	p.ReleaseID = rawReleaseID

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	job := fetchJob(t, c, p.Namespace, p.JobName)

	// Annotations carry the raw values verbatim.
	assert.Equal(t, rawNodeID, job.Annotations[annotationNodeID])
	assert.Equal(t, rawReleaseID, job.Annotations[annotationReleaseID])

	// Labels are sanitized (differ from raw) — proving annotations are the
	// authoritative carrier, not the labels.
	assert.NotEqual(t, rawNodeID, job.Labels["node-id"])
	assert.Equal(t, sanitizeK8sLabel(rawNodeID), job.Labels["node-id"])
	assert.Equal(t, sanitizeK8sLabel(rawReleaseID), job.Labels["release-id"])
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
	_, err := buildValidationPodSpec(p)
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

	_, err := buildValidationPodSpec(p)
	require.ErrorIs(t, err, events.ErrPermanent)
}

// TestSanitizeK8sLabel_DbtTestIDIsValid verifies that a dbt test's node id — long
// and dotted — still sanitizes into a valid Kubernetes label value.
func TestSanitizeK8sLabel_DbtTestIDIsValid(t *testing.T) {
	id := "test.service_2.relationships_tbind_customer_id__id__ref_customers_.9f8e7d6c5b4a39281706f5e4d3c2b1a0"
	got := sanitizeK8sLabel(id)
	assert.Empty(t, validation.IsValidLabelValue(got), "sanitized %q is not a valid label value", got)
}

// TestCreateValidationJob_LongDbtTestTableNameLabelIsValid verifies that a dbt
// test's TableName — the test's manifest `name`, which dbt does not shorten and
// which for an accepted_values test grows long and carries dots and commas —
// is sanitized into a valid Kubernetes label value on the emitted Job. An
// unsanitized value would exceed 63 chars or carry out-of-charset characters,
// and the API server would reject the whole validation Job before any bind
// check ran. The raw identity is preserved elsewhere (the TABLE_NAME env var
// and the node-id annotation), so sanitizing the label is safe.
func TestCreateValidationJob_LongDbtTestTableNameLabelIsValid(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpCheckBinds)
	p.NodeType = pkg_model.NodeTypeDbtTest
	// A dbt accepted_values test name: dotted, comma-bearing, and well over 63
	// chars — exactly the shape that breaks a raw label value.
	p.TableName = "accepted_values_orders_status__placed__shipped__delivered__cancelled__returned__" +
		"refunded__on_hold__backordered__partially_shipped"
	require.Greater(t, len(p.TableName), 63, "fixture must exceed the 63-char label cap")

	require.NoError(t, c.CreateValidationJob(context.Background(), p))
	job := fetchJob(t, c, p.Namespace, p.JobName)

	labelValue := job.Labels["table_name"]
	assert.Empty(t, validation.IsValidLabelValue(labelValue),
		"table_name label %q is not a valid Kubernetes label value", labelValue)
	assert.Empty(t, validation.IsValidLabelValue(job.Spec.Template.Labels["table_name"]),
		"pod-template table_name label %q is not a valid Kubernetes label value",
		job.Spec.Template.Labels["table_name"])
	// The raw name is preserved verbatim in the TABLE_NAME env var, so
	// sanitizing the label loses no identity the runner depends on.
	assert.Equal(t, p.TableName, envByName(job.Spec.Template.Spec, "TABLE_NAME"))
}

func TestCreateValidationJob_BuildFromProd_SingleContainerNoS3(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	c := newValidationTestClient()
	p := validationParams()
	p.JobName = "validate-orders-rel123-from-prod"
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = "" // build_from_prod nodes have no candidate SQL

	require.NoError(t, c.CreateValidationJob(context.Background(), p))
	spec := fetchJob(t, c, p.Namespace, p.JobName).Spec.Template.Spec

	assert.Empty(t, spec.InitContainers, "build_from_prod has no fetch init container")
	assert.Empty(t, volumeNames(spec), "build_from_prod needs no shared emptyDir, only its /tmp")
	require.Len(t, spec.Containers, 1)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envByName(spec, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envByName(spec, "PROD_SCHEMA"))
	assert.Empty(t, envByName(spec, "AWS_SECRET_ACCESS_KEY"), "build_from_prod must not carry S3 creds")
	assert.Empty(t, envByName(spec, "CANDIDATE_SQL_PATH"),
		"build_from_prod has no fetch sidecar/emptyDir, so it must not carry CANDIDATE_SQL_PATH")
}

func repeatStr(s string, n int) string {
	out := ""
	for i := 0; i < n; i++ {
		out += s
	}
	return out
}

func TestCreateValidationJob_IsIdempotent_AlreadyExists(t *testing.T) {
	p := validationParams()
	existing := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      p.JobName,
			Namespace: p.Namespace,
			Labels:    map[string]string{"app": "dbt-job", "preexisting": "true"},
		},
	}
	c := newValidationTestClient(existing)

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	// The pre-existing Job is untouched: our create was a no-op, not an overwrite.
	job := fetchJob(t, c, p.Namespace, p.JobName)
	assert.Equal(t, "true", job.Labels["preexisting"])
}

// TestCreateValidationJob_DefaultsToPullAlways verifies that, with no override,
// validation Jobs are built with imagePullPolicy=Always so that a re-push to a
// mutable tag is picked up on the next run. Side-loaded clusters override this
// via VALIDATION_IMAGE_PULL_POLICY (see the next test).
func TestCreateValidationJob_DefaultsToPullAlways(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE_PULL_POLICY", "")
	c := newValidationTestClient()
	p := validationParams()

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	job := fetchJob(t, c, p.Namespace, p.JobName)
	require.Len(t, job.Spec.Template.Spec.Containers, 1)
	assert.Equal(t, corev1.PullAlways, job.Spec.Template.Spec.Containers[0].ImagePullPolicy,
		"validation job must default to PullAlways so a re-pushed mutable project tag is actually re-pulled")
}

// TestCreateValidationJob_PullPolicyOverride verifies that environments which
// load images straight into the node cache and have no registry to pull from
// can set VALIDATION_IMAGE_PULL_POLICY to IfNotPresent (or Never) so the
// locally-loaded image is used instead of an ErrImagePull. Any unrecognized
// value falls back to the prod-safe PullAlways.
func TestCreateValidationJob_PullPolicyOverride(t *testing.T) {
	cases := []struct {
		env  string
		want corev1.PullPolicy
	}{
		{"IfNotPresent", corev1.PullIfNotPresent},
		{"Never", corev1.PullNever},
		{"Always", corev1.PullAlways},
		{"bogus", corev1.PullAlways},
	}
	for _, tc := range cases {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv("VALIDATION_IMAGE_PULL_POLICY", tc.env)
			c := newValidationTestClient()
			p := validationParams()

			require.NoError(t, c.CreateValidationJob(context.Background(), p))

			job := fetchJob(t, c, p.Namespace, p.JobName)
			require.Len(t, job.Spec.Template.Spec.Containers, 1)
			assert.Equal(t, tc.want, job.Spec.Template.Spec.Containers[0].ImagePullPolicy)
		})
	}
}

// execution-controller bakes in no engine: with VALIDATION_IMAGE unset the node fails
// permanently rather than silently defaulting to one engine. The SRE sets
// VALIDATION_IMAGE (Helm/compose) to the chosen engine's runner image.
func TestCreateValidationJob_MissingImageErrors(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "")
	c := newValidationTestClient()
	p := validationParams()

	err := c.CreateValidationJob(context.Background(), p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "VALIDATION_IMAGE not configured")
}

// The validation container gets its warehouse credentials from the operator-owned
// Secret named by VALIDATION_WAREHOUSE_SECRET (envFrom), never inline DBT_POSTGRES_*.
func TestCreateValidationJob_AttachesWarehouseSecretEnvFrom(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	c := newValidationTestClient()
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = ""

	require.NoError(t, c.CreateValidationJob(context.Background(), p))
	main := fetchJob(t, c, p.Namespace, p.JobName).Spec.Template.Spec.Containers[0]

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
func TestCreateValidationJob_MissingWarehouseSecretErrors(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")
	c := newValidationTestClient()
	p := validationParams()

	err := c.CreateValidationJob(context.Background(), p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "warehouse secret")
}

// An explicit VALIDATION_IMAGE override is used verbatim (no prefixing).
func TestCreateValidationJob_VALIDATION_IMAGE_OverrideUsedVerbatim(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/acme/continuo-validator:v3")
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := newValidationTestClient()
	p := validationParams()

	require.NoError(t, c.CreateValidationJob(context.Background(), p))

	job := fetchJob(t, c, p.Namespace, p.JobName)
	assert.Equal(t, "ghcr.io/acme/continuo-validator:v3", job.Spec.Template.Spec.Containers[0].Image)
}

// VALIDATION_OP defaults to build_from_sql when unset; PROD_SCHEMA is forwarded
// from params. Plan 3 will set these per node.
func TestCreateValidationJob_SetsValidationOpAndProdSchema(t *testing.T) {
	c := newValidationTestClient()

	// default op when params leave it empty
	p := validationParams()
	require.NoError(t, c.CreateValidationJob(context.Background(), p))
	job := fetchJob(t, c, p.Namespace, p.JobName)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), envByName(job.Spec.Template.Spec, "VALIDATION_OP"))

	// explicit build_from_prod op + prod schema forwarded; build_from_prod nodes have no candidate SQL.
	p2 := validationParams()
	p2.JobName = "validate-orders-rel123-from-prod"
	p2.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p2.ProdSchema = "analytics"
	p2.CandidateArtifactURI = ""
	require.NoError(t, c.CreateValidationJob(context.Background(), p2))
	job2 := fetchJob(t, c, p2.Namespace, p2.JobName)
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envByName(job2.Spec.Template.Spec, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envByName(job2.Spec.Template.Spec, "PROD_SCHEMA"))
}

// TestCreateValidationJob_BuildFromSql_EmptyCandidateURIErrors verifies that a
// build_from_sql validation job with no CandidateArtifactURI fails with a permanent
// error at job-build time rather than producing a pod that fails at runtime.
func TestCreateValidationJob_BuildFromSql_EmptyCandidateURIErrors(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.CandidateArtifactURI = "" // omit the required URI

	err := c.CreateValidationJob(context.Background(), p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
}

// TestCreateValidationJob_UnknownOpErrors verifies that an unrecognised
// ValidationOp returns a permanent error rather than silently falling through
// to a default pod shape. A future op must be explicitly named; unknown ops are
// treated as permanent failures so the release is not silently misvalidated.
func TestCreateValidationJob_UnknownOpErrors(t *testing.T) {
	c := newValidationTestClient()
	p := validationParams()
	p.ValidationOp = "bogus_op"

	err := c.CreateValidationJob(context.Background(), p)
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
// candidate-fetch init container (the s3-sidecar image) stages the file in the
// candidate folder; the runtime container reads it there, read-only, with the
// table list it points at the candidate schema, and holds no storage keys.
func TestBuildValidationPodSpec_StagesTheNodesCompiledSQLForTheRuntime(t *testing.T) {
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	for _, op := range []pkg_model.ValidationOp{pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds} {
		p := validationParams()
		p.ValidationOp = string(op)

		spec, err := buildValidationPodSpec(p)
		require.NoError(t, err, op)

		fetch := containerNamed(t, spec, "candidate-fetch")
		assert.Equal(t, s3SidecarImage(), fetch.Image, op)
		assert.Equal(t, []string{"python", "/candidate_fetcher.py"}, fetch.Command, op)
		fetchEnv := envMap(fetch.Env)
		assert.Equal(t, p.CandidateArtifactURI, fetchEnv["CANDIDATE_OBJECT_URI"], op)
		assert.Equal(t, "/candidate/compiled.sql", fetchEnv["CANDIDATE_DEST"], op)
		assertS3KeyFromJobSecret(t, fetch, "AWS_ACCESS_KEY_ID")
		staged, ok := mountAt(fetch, "/candidate")
		require.True(t, ok, op)
		assert.False(t, staged.ReadOnly, op)

		main := containerNamed(t, spec, "dbt-job")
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
		assert.Equal(t, staged.Name, read.Name, op)
	}
}

// A node whose upstreams have no table in the candidate schema still gets the
// list: an empty one, which the runtime requires.
func TestBuildValidationPodSpec_GivesAnEmptyTableList(t *testing.T) {
	p := validationParams()
	p.CandidateTables = nil

	spec, err := buildValidationPodSpec(p)
	require.NoError(t, err)

	assert.Equal(t, "[]", envMap(containerNamed(t, spec, "dbt-job").Env)["CANDIDATE_TABLES"])
}

// A Python node's validation reads its spec from the candidate folder too. Only
// a python-csv node's runtime container keeps storage keys: it reads its CSV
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

		spec, err := buildValidationPodSpec(p)
		require.NoError(t, err, tc.nodeType)

		fetchEnv := envMap(containerNamed(t, spec, "candidate-fetch").Env)
		assert.Equal(t, p.CandidateArtifactURI, fetchEnv["CANDIDATE_OBJECT_URI"], tc.nodeType)
		assert.Equal(t, "/candidate/spec.json", fetchEnv["CANDIDATE_DEST"], tc.nodeType)

		main := containerNamed(t, spec, "dbt-job")
		env := envMap(main.Env)
		assert.Equal(t, "/candidate/spec.json", env["CANDIDATE_SPEC_PATH"], tc.nodeType)
		assert.JSONEq(t, `[["analytics","stg_orders"]]`, env["CANDIDATE_TABLES"], tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SPEC_URI", tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SQL_PATH", tc.nodeType)
		_, hasKey := envVarByName(main, "AWS_ACCESS_KEY_ID")
		assert.Equal(t, tc.keys, hasKey, tc.nodeType)
	}
}

// A build from production reads no file: it has no init container.
func TestBuildValidationPodSpec_BuildFromProdStagesNothing(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"

	spec, err := buildValidationPodSpec(p)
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

		_, err := buildValidationPodSpec(p)

		require.ErrorIs(t, err, events.ErrPermanent, op)
		assert.Contains(t, err.Error(), "submit the release again", op)
	}
}
