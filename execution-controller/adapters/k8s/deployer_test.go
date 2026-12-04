package k8s

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDeploy_PythonNode_CreatesTheJob verifies the run path dispatches a
// python-node: Deploy reaches CreateQueryJob and builds the pod that runs
// the node's own image with the harness's environment.
func TestDeploy_PythonNode_CreatesTheJob(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")
	client := newValidationTestClient()
	d := NewDeployer(client, "default", 15*time.Minute, 24*time.Hour)

	err := d.Deploy(context.Background(), deploy.JobSpec{
		JobName:        "run-py-probe",
		TaskID:         "task-1",
		ProjectName:    "svc-py",
		SchemaName:     "analytics",
		TableName:      "py_probe",
		NodeType:       string(pkg_model.NodeTypePythonNode),
		ImageTag:       "ghcr.io/acme/marketing-py:12-abc1234",
		TimeoutSeconds: 3600,
	})
	require.NoError(t, err)

	podSpec := fetchJob(t, client, "default", "run-py-probe").Spec.Template.Spec
	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", podSpec.Containers[0].Image)
	assert.Equal(t, "analytics.py_probe", envByName(podSpec, "NODE_ID"))
}

// TestDeployValidation_PythonNode_BuildsTheValidationPod proves the run and
// validation paths build different pods for the same node type: validation
// routes a python-node through the build_from_columns runner with its
// spec URI, not through the runtime image the run path dispatches. It exercises
// DeployValidation itself (through a fake-clientset K8sClient) rather than just
// ParseNodeType, so a change that let the run path's pod leak into validation
// would fail here.
func TestDeployValidation_PythonNode_BuildsTheValidationPod(t *testing.T) {
	client := newValidationTestClient()
	d := NewDeployer(client, "default", 15*time.Minute, 24*time.Hour)

	spec := deploy.ValidationJobSpec{
		JobName:              "validate-py-rel123",
		ReleaseID:            "rel123",
		NodeID:               "svc-py.py_probe",
		ProjectName:          "svc-py",
		SchemaName:           "analytics",
		TableName:            "py_probe",
		NodeType:             string(pkg_model.NodeTypePythonNode),
		ImageTag:             "img",
		CandidateSchema:      "candidate_rel123",
		CandidateArtifactURI: "s3://continuo-artifacts/candidate-sql/rel123/svc-py.py_probe.json",
		ValidationOp:         string(pkg_model.ValidationOpBuildFromColumns),
		CandidateTables:      [][2]string{{"analytics", "upstream_a"}},
	}

	err := d.DeployValidation(context.Background(), spec)
	require.NoError(t, err, "python-node must build a validation Job on the validation path")

	job := fetchJob(t, client, "default", "validate-py-rel123")
	podSpec := job.Spec.Template.Spec
	assert.Equal(t, "s3://continuo-artifacts/candidate-sql/rel123/svc-py.py_probe.json",
		envOf(containerNamed(t, podSpec, "candidate-fetch"), "CANDIDATE_OBJECT_URI"),
		"the Job actually built for a python-node validation node, not a stub")
	assert.Equal(t, candidateSpec, envByName(podSpec, "CANDIDATE_SPEC_PATH"))
	assert.JSONEq(t, `[["analytics","upstream_a"]]`, envByName(podSpec, "CANDIDATE_TABLES"))
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromColumns), envByName(podSpec, "VALIDATION_OP"))
}

// TestCompileParamsFromSpec_MapsAllFields pins DeployCompile's spec→params
// field threading: every field a fully-populated deploy.ValidationJobSpec
// carries into a compile Job (including the parse-free fields CandidateSchema,
// ParseProdS3URI, ParseCandidateS3URI, plus the pre-existing ManifestS3URI)
// must land on the resulting ValidationJobParams unchanged. A refactor that
// silently drops a field flips one of these assertions.
func TestCompileParamsFromSpec_MapsAllFields(t *testing.T) {
	spec := deploy.ValidationJobSpec{
		JobName:              "compile-svc-rel123",
		ReleaseID:            "rel123",
		NodeID:               "svc.orders",
		ProjectName:          "service-1",
		SchemaName:           "analytics",
		TableName:            "orders",
		NodeType:             string(pkg_model.NodeTypeDbtModel),
		ImageTag:             "abc123",
		CandidateSchema:      "candidate_rel123",
		CandidateArtifactURI: "s3://continuo/svc/orders.sql",
		ValidationOp:         string(pkg_model.ValidationOpBuildFromSQL),
		ProdSchema:           "prod_schema",
		ManifestS3URI:        "s3://continuo/svc/rel123/manifest.json",
		ParseProdS3URI:       "s3://continuo/svc/rel123/parse/prod.msgpack",
		ParseCandidateS3URI:  "s3://continuo/svc/rel123/parse/candidate.msgpack",
		SourceOverlayURI:     "s3://continuo/svc/rel123/source-overlay.tar.gz",
	}

	params, err := compileParamsFromSpec(spec, "default")
	require.NoError(t, err)

	// Fields DeployCompile threads through onto ValidationJobParams.
	assert.Equal(t, "compile-svc-rel123", params.JobName)
	assert.Equal(t, "rel123", params.ReleaseID)
	assert.Equal(t, "svc.orders", params.NodeID)
	assert.Equal(t, "service-1", params.ProjectName)
	assert.Equal(t, pkg_model.NodeTypeDbtModel, params.NodeType)
	assert.Equal(t, "abc123", params.ImageTag)
	assert.Equal(t, "s3://continuo/svc/rel123/manifest.json", params.ManifestS3URI)
	assert.Equal(t, "candidate_rel123", params.CandidateSchema)
	assert.Equal(t, "s3://continuo/svc/rel123/parse/prod.msgpack", params.ParseProdS3URI)
	assert.Equal(t, "s3://continuo/svc/rel123/parse/candidate.msgpack", params.ParseCandidateS3URI)
	assert.Equal(t, "s3://continuo/svc/rel123/source-overlay.tar.gz", params.SourceOverlayURI)
	assert.Equal(t, "default", params.Namespace)

	// Fields DeployCompile deliberately does NOT set (SchemaName/TableName/
	// ValidationOp/ProdSchema/CandidateArtifactURI belong to DeployValidation and
	// DeploySeedBuild, not the compile Job).
	assert.Empty(t, params.SchemaName)
	assert.Empty(t, params.TableName)
	assert.Empty(t, params.ValidationOp)
	assert.Empty(t, params.ProdSchema)
	assert.Empty(t, params.CandidateArtifactURI)
}

// TestCompileParamsFromSpec_EmptyNodeType verifies compile Jobs tolerate an
// empty NodeType (they compile the full project manifest, not a single dbt
// node) instead of erroring on ParseNodeType("").
func TestCompileParamsFromSpec_EmptyNodeType(t *testing.T) {
	spec := deploy.ValidationJobSpec{JobName: "compile-svc-rel123", ProjectName: "service-1", ImageTag: "abc123"}

	params, err := compileParamsFromSpec(spec, "default")

	require.NoError(t, err)
	assert.Equal(t, pkg_model.NodeType(""), params.NodeType)
}

// TestCompileParamsFromSpec_InvalidNodeTypeErrors verifies an unparseable
// NodeType is reported as a permanent error rather than silently ignored.
func TestCompileParamsFromSpec_InvalidNodeTypeErrors(t *testing.T) {
	spec := deploy.ValidationJobSpec{JobName: "compile-svc-rel123", ProjectName: "service-1", NodeType: "not-a-real-type"}

	_, err := compileParamsFromSpec(spec, "default")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "invalid node type")
}

// TestDeployCompile_CreatesJobWithMappedFields is an end-to-end sanity check
// that DeployCompile's use of compileParamsFromSpec still produces a real Job
// via the K8s client: the manifest upload env var (the one new-field sibling
// already wired into the pod spec — see client.go buildCompilePodSpec) proves
// ManifestS3URI threads all the way from spec to the created Job.
// CandidateSchema/ParseProdS3URI/ParseCandidateS3URI are asserted at the
// params-mapping level above; their pod-spec wiring is covered separately
// in the buildCompilePodSpec tests.
func TestDeployCompile_CreatesJobWithMappedFields(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	client := newValidationTestClient()
	d := NewDeployer(client, "default", 15*time.Minute, 24*time.Hour)

	spec := deploy.ValidationJobSpec{
		JobName:             "compile-svc-rel123",
		ReleaseID:           "rel123",
		NodeID:              "svc.orders",
		ProjectName:         "service-1",
		ImageTag:            "abc123",
		CandidateSchema:     "candidate_rel123",
		ManifestS3URI:       "s3://continuo/svc/rel123/manifest.json",
		ParseProdS3URI:      "s3://continuo/svc/rel123/parse/prod.msgpack",
		ParseCandidateS3URI: "s3://continuo/svc/rel123/parse/candidate.msgpack",
	}

	require.NoError(t, d.DeployCompile(context.Background(), spec))

	job := fetchJob(t, client, "default", "compile-svc-rel123")
	podSpec := job.Spec.Template.Spec
	require.Equal(t, "compile", podSpec.InitContainers[1].Name)
	assert.Equal(t, "carolsimone/service-1:abc123", podSpec.InitContainers[1].Image)
	assert.Equal(t, "s3://continuo/svc/rel123/manifest.json", envByName(podSpec, "MANIFEST_S3_URI"))
	assert.Equal(t, "s3://continuo/svc/rel123/compile-extras.json", envByName(podSpec, "COMPILE_EXTRAS_S3_URI"))
	assert.Equal(t, "rel123", job.Annotations[annotationReleaseID])
	assert.Equal(t, "svc.orders", job.Annotations[annotationNodeID])
	assert.Equal(t, "compile", job.Spec.Template.Labels["mode"])
}

// TestDeploySeedBuild_ThreadsSourceOverlayURI verifies the seed-build deploy
// path forwards a fix's source overlay from the domain spec onto
// the Job it creates. A dropped field here silently verifies a proposed seed
// fix against the checked-in CSV instead of the proposed one.
func TestDeploySeedBuild_ThreadsSourceOverlayURI(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	t.Setenv("S3_BUCKET", "")
	client := newValidationTestClient()
	d := NewDeployer(client, "default", 15*time.Minute, 24*time.Hour)

	err := d.DeploySeedBuild(context.Background(), deploy.ValidationJobSpec{
		JobName:          "seedbuild-verify-fx",
		ReleaseID:        "verify-rel-1-core-a1",
		NodeID:           "seed.core.fx",
		ProjectName:      "core",
		SchemaName:       "analytics",
		TableName:        "fx",
		NodeType:         string(pkg_model.NodeTypeDbtSeed),
		ImageTag:         "abc123",
		CandidateSchema:  "_candidate_verify_rel_1",
		SourceOverlayURI: "s3://continuo/core/verify-rel-1-core-a1/source-overlay.tar.gz",
	})
	require.NoError(t, err)

	spec := fetchJob(t, client, "default", "seedbuild-verify-fx").Spec.Template.Spec
	require.Equal(t, []string{"continuo-dbt-setup", "overlay"}, containerNames(spec.InitContainers))
	assert.Equal(t, "s3://continuo/core/verify-rel-1-core-a1/source-overlay.tar.gz",
		envOf(spec.InitContainers[1], "SOURCE_OVERLAY_URI"))
}

// TestJobParamsFromSpec_CarriesSecretRef verifies the run path threads the
// python-api Secret name from the JobSpec onto the job params.
func TestJobParamsFromSpec_CarriesSecretRef(t *testing.T) {
	spec := deploy.JobSpec{ //nolint:gosec // G101: secret_ref names a Kubernetes Secret, not a credential
		JobName:     "run-fx",
		ProjectName: "svc-py",
		SchemaName:  "analytics",
		TableName:   "fx",
		NodeType:    string(pkg_model.NodeTypePythonApi),
		ImageTag:    "ghcr.io/acme/py:1",
		SecretRef:   "continuo-api-fx",
		ContentHash: "sha256:91d4c0",
	}

	params := jobParamsFromSpec(spec, pkg_model.NodeTypePythonApi, "default")

	assert.Equal(t, "sha256:91d4c0", params.ContentHash)
	assert.Equal(t, "continuo-api-fx", params.SecretRef)
	assert.Equal(t, "ghcr.io/acme/py:1", params.ImageTag)
	assert.Equal(t, "default", params.Namespace)
	assert.Empty(t, jobParamsFromSpec(deploy.JobSpec{}, pkg_model.NodeTypeDbtModel, "default").SecretRef)
}

// The dependents check a seed-build request carries reaches the Job the Deployer
// creates, as the last init container.
func TestDeploySeedBuild_ThreadsTheDependentsCheck(t *testing.T) {
	setDependentsCheckEnv(t)
	client := newValidationTestClient()
	d := NewDeployer(client, "default", 15*time.Minute, 24*time.Hour)

	err := d.DeploySeedBuild(context.Background(), deploy.ValidationJobSpec{
		JobName: "seedbuild-fx-rates", ReleaseID: "rel-1", NodeID: "analytics.seed_fx_rates_eur",
		ProjectName: "analytics", SchemaName: "analytics", TableName: "seed_fx_rates_eur",
		NodeType: string(pkg_model.NodeTypeDbtSeed), ImageTag: "abc123", CandidateSchema: "_candidate_rel_1",
		DependentsCheck: &seedreload.DependentsCheck{Mode: seedreload.ReportMode, Family: warehouse.SchemaBound, Relation: "analytics.seed_fx_rates_eur"},
	})
	require.NoError(t, err)

	inits := fetchJob(t, client, "default", "seedbuild-fx-rates").Spec.Template.Spec.InitContainers
	require.NotEmpty(t, inits)
	assert.Equal(t, model.DependentsCheckContainer, inits[len(inits)-1].Name)
}
