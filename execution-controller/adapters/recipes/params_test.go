package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A python-node task's recipe runs the node's own image with the harness's
// environment.
func TestTaskRecipe_APythonNodeRunsItsOwnImage(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "warehouse-conn")

	plan, err := testBuilder().TaskRecipe(deploy.JobSpec{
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

	assert.Equal(t, "ghcr.io/acme/marketing-py:12-abc1234", plan.Recipe.Main().Image)
	assert.Equal(t, "analytics.py_probe", envOf(plan.Recipe.Main(), "NODE_ID"))
}

// TestCompileParamsOf_MapsAllFields pins the compile leg's spec→params field
// threading: every field a fully-populated deploy.ValidationJobSpec carries
// into a compile Job (including the parse-free fields CandidateSchema,
// ParseProdS3URI, ParseCandidateS3URI, plus ManifestS3URI) must land on the
// resulting legParams unchanged. A refactor that silently drops a field flips
// one of these assertions.
func TestCompileParamsOf_MapsAllFields(t *testing.T) {
	spec := deploy.ValidationJobSpec{
		JobName:              "compile-svc-rel123",
		ReleaseID:            "rel123",
		NodeID:               "svc.orders",
		ProjectName:          "service-1",
		SchemaName:           "analytics",
		TableName:            "orders",
		NodeType:             string(pkg_model.NodeTypeDbtModel),
		ImageTag:             "abc123",
		ImageDigest:          teamDigest,
		CandidateSchema:      "candidate_rel123",
		CandidateArtifactURI: "s3://continuo/svc/orders.sql",
		ValidationOp:         string(pkg_model.ValidationOpBuildFromSQL),
		ProdSchema:           "prod_schema",
		ManifestS3URI:        "s3://continuo/svc/rel123/manifest.json",
		ParseProdS3URI:       "s3://continuo/svc/rel123/parse/prod.msgpack",
		ParseCandidateS3URI:  "s3://continuo/svc/rel123/parse/candidate.msgpack",
		SourceOverlayURI:     "s3://continuo/svc/rel123/source-overlay.tar.gz",
	}

	params, err := compileParamsOf(spec)
	require.NoError(t, err)

	// Fields the compile leg threads through onto legParams.
	assert.Equal(t, "compile-svc-rel123", params.JobName)
	assert.Equal(t, "rel123", params.ReleaseID)
	assert.Equal(t, "svc.orders", params.NodeID)
	assert.Equal(t, "service-1", params.ProjectName)
	assert.Equal(t, pkg_model.NodeTypeDbtModel, params.NodeType)
	assert.Equal(t, "abc123", params.ImageTag)
	assert.Equal(t, teamDigest, params.ImageDigest)
	assert.Equal(t, "s3://continuo/svc/rel123/manifest.json", params.ManifestS3URI)
	assert.Equal(t, "candidate_rel123", params.CandidateSchema)
	assert.Equal(t, "s3://continuo/svc/rel123/parse/prod.msgpack", params.ParseProdS3URI)
	assert.Equal(t, "s3://continuo/svc/rel123/parse/candidate.msgpack", params.ParseCandidateS3URI)
	assert.Equal(t, "s3://continuo/svc/rel123/source-overlay.tar.gz", params.SourceOverlayURI)

	// Fields the compile leg deliberately does NOT set (SchemaName/TableName/
	// ValidationOp/ProdSchema/CandidateArtifactURI belong to a validation or a
	// seed build, not the compile Job).
	assert.Empty(t, params.SchemaName)
	assert.Empty(t, params.TableName)
	assert.Empty(t, params.ValidationOp)
	assert.Empty(t, params.ProdSchema)
	assert.Empty(t, params.CandidateArtifactURI)
}

// TestCompileParamsOf_EmptyNodeType verifies compile Jobs tolerate an empty
// NodeType (they compile the full project manifest, not a single dbt node)
// instead of erroring on ParseNodeType("").
func TestCompileParamsOf_EmptyNodeType(t *testing.T) {
	spec := deploy.ValidationJobSpec{JobName: "compile-svc-rel123", ProjectName: "service-1", ImageTag: "abc123"}

	params, err := compileParamsOf(spec)

	require.NoError(t, err)
	assert.Equal(t, pkg_model.NodeType(""), params.NodeType)
}

// TestCompileParamsOf_InvalidNodeTypeErrors verifies an unparseable NodeType
// is reported as a permanent error rather than silently ignored.
func TestCompileParamsOf_InvalidNodeTypeErrors(t *testing.T) {
	spec := deploy.ValidationJobSpec{JobName: "compile-svc-rel123", ProjectName: "service-1", NodeType: "not-a-real-type"}

	_, err := compileParamsOf(spec)

	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "invalid node type")
}

// TestTaskParamsOf_CarriesSecretRef verifies the run path threads the
// python-api Secret name and the content hash from the JobSpec onto the task
// params.
func TestTaskParamsOf_CarriesSecretRef(t *testing.T) {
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

	params := taskParamsOf(spec, pkg_model.NodeTypePythonApi)

	assert.Equal(t, "sha256:91d4c0", params.ContentHash)
	assert.Equal(t, "continuo-api-fx", params.SecretRef)
	assert.Equal(t, "ghcr.io/acme/py:1", params.ImageTag)
	assert.Empty(t, taskParamsOf(deploy.JobSpec{}, pkg_model.NodeTypeDbtModel).SecretRef)
}
