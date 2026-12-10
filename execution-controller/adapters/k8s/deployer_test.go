package k8s

import (
	"context"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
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
