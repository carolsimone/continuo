package recipes

import (
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validationParams() legParams {
	return legParams{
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
		// ValidationOp/ProdSchema intentionally empty here -> defaults exercised.
	}
}

func TestValidationPod_BuildsExpectedCommand_DbtSeed(t *testing.T) {
	c := testBuilder()
	p := validationParams()
	p.NodeType = pkg_model.NodeTypeDbtSeed
	p.TableName = "country_codes"

	r := legRecipeOf(t, c, validationLeg, p)
	assert.Equal(t, []string{"dbt-job"}, containerNames(r.Containers))
	assert.Equal(t,
		[]string{"continuo-runtime", "validation-op"},
		r.Main().Command)
}

// TestValidationPod_BuildFromColumns_EmptyURIFailsPermanently mirrors
// the build_from_sql empty-URI guard: a build_from_columns node with no
// CandidateArtifactURI can never succeed, so it fails permanently with an
// actionable reason instead of launching a pod that can only error.
func TestValidationPod_BuildFromColumns_EmptyURIFailsPermanently(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/continuo-python-runtime-postgres:test")
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "wh-secret")
	p := legParams{JobName: "vj", NodeID: "n1", NodeType: pkg_model.NodeTypePythonNode,
		ValidationOp: string(pkg_model.ValidationOpBuildFromColumns)}
	_, err := validationPod(p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "candidate_artifact_uri missing from build_from_columns")
}

// TestValidationPod_CheckBindsRequiresTheArtifact mirrors the
// build_from_sql empty-URI guard: a check_binds node with no CandidateArtifactURI
// can never succeed (there is no SQL to EXPLAIN), so it fails permanently.
func TestValidationPod_CheckBindsRequiresTheArtifact(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpCheckBinds)
	p.CandidateArtifactURI = ""

	_, err := validationPod(p)
	require.ErrorIs(t, err, events.ErrPermanent)
}

// A dbt test's node id — long and dotted — and a candidate schema, which
// starts with "_", still become label values Kubernetes accepts.
func TestLabelValue_IsAKubernetesLabelValue(t *testing.T) {
	for _, s := range []string{
		"test.service_2.relationships_tbind_customer_id__id__ref_customers_.9f8e7d6c5b4a39281706f5e4d3c2b1a0",
		"_candidate_e2e_rel_669e6eb5",
		"a b/c:d",
		"",
	} {
		got := labelValue(s)
		assert.True(t, isLabelValue(got), "labelValue(%q) = %q is not a label value", s, got)
	}
	assert.Equal(t, "candidate_e2e_rel_669e6eb5", labelValue("_candidate_e2e_rel_669e6eb5"))
}

func TestValidationPod_BuildFromProd_SingleContainerNoS3(t *testing.T) {
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-secret")
	c := testBuilder()
	p := validationParams()
	p.JobName = "validate-orders-rel123-from-prod"
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = "" // build_from_prod nodes have no candidate SQL

	r := legRecipeOf(t, c, validationLeg, p)

	assert.Equal(t, []string{"dbt-job"}, containerNames(r.Containers), "build_from_prod has no init container")
	assert.Empty(t, scratchNames(r), "build_from_prod needs no scratch folder, only its /tmp")
	main := r.Main()
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envOf(main, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envOf(main, "PROD_SCHEMA"))
	assert.False(t, setsEnv(main, "AWS_SECRET_ACCESS_KEY"), "build_from_prod must not carry S3 creds")
	assert.False(t, setsEnv(main, "CANDIDATE_SQL_PATH"),
		"build_from_prod reads no staged file, so it must not carry CANDIDATE_SQL_PATH")
}

// execution-controller bakes in no engine: with VALIDATION_IMAGE unset the node fails
// permanently rather than silently defaulting to one engine. The SRE sets
// VALIDATION_IMAGE (Helm/compose) to the chosen engine's runner image.
func TestValidationPod_MissingImageErrors(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "")
	c := testBuilder()
	p := validationParams()

	err := legErr(c, validationLeg, p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "VALIDATION_IMAGE not configured")
}

// The validation container gets its warehouse credentials from the keys of the
// operator-owned Secret VALIDATION_WAREHOUSE_SECRET names, never inline
// DBT_POSTGRES_*.
func TestValidationPod_GetsTheWarehouseSecret(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "continuo-warehouse-validation")
	c := testBuilder()
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"
	p.CandidateArtifactURI = ""

	main := legRecipeOf(t, c, validationLeg, p).Main()

	assert.Equal(t, []string{"continuo-warehouse-validation"}, main.Secrets)
	for _, e := range main.Env {
		assert.NotContains(t, e.Name, "DBT_POSTGRES_",
			"warehouse creds must come from the Secret, not inline env")
	}
}

// Without VALIDATION_WAREHOUSE_SECRET configured, validation cannot connect to the
// warehouse, so the node fails permanently with an actionable reason.
func TestValidationPod_MissingWarehouseSecretErrors(t *testing.T) {
	t.Setenv("VALIDATION_WAREHOUSE_SECRET", "")
	c := testBuilder()
	p := validationParams()

	err := legErr(c, validationLeg, p)
	require.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "warehouse secret")
}

// An explicit VALIDATION_IMAGE override is used verbatim (no prefixing).
func TestValidationPod_VALIDATION_IMAGE_OverrideUsedVerbatim(t *testing.T) {
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/acme/continuo-validator:v3")
	t.Setenv("DOCKERHUB_USERNAME", "carolsimone")
	c := testBuilder()
	p := validationParams()

	assert.Equal(t, "ghcr.io/acme/continuo-validator:v3", legRecipeOf(t, c, validationLeg, p).Main().Image)
}

// VALIDATION_OP defaults to build_from_sql when unset; PROD_SCHEMA is forwarded
// from params.
func TestValidationPod_SetsValidationOpAndProdSchema(t *testing.T) {
	c := testBuilder()

	// default op when params leave it empty
	p := validationParams()
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromSQL), envOf(legRecipeOf(t, c, validationLeg, p).Main(), "VALIDATION_OP"))

	// explicit build_from_prod op + prod schema forwarded; build_from_prod nodes have no candidate SQL.
	p2 := validationParams()
	p2.JobName = "validate-orders-rel123-from-prod"
	p2.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p2.ProdSchema = "analytics"
	p2.CandidateArtifactURI = ""
	main2 := legRecipeOf(t, c, validationLeg, p2).Main()
	assert.Equal(t, string(pkg_model.ValidationOpBuildFromProd), envOf(main2, "VALIDATION_OP"))
	assert.Equal(t, "analytics", envOf(main2, "PROD_SCHEMA"))
}

// TestValidationPod_BuildFromSql_EmptyCandidateURIErrors verifies that a
// build_from_sql validation job with no CandidateArtifactURI fails with a permanent
// error before any recipe rather than producing a pod that fails at runtime.
func TestValidationPod_BuildFromSql_EmptyCandidateURIErrors(t *testing.T) {
	c := testBuilder()
	p := validationParams()
	p.CandidateArtifactURI = "" // omit the required URI

	err := legErr(c, validationLeg, p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
}

// TestValidationPod_UnknownOpErrors verifies that an unrecognised
// ValidationOp returns a permanent error rather than silently falling through
// to a default pod shape. A future op must be explicitly named; unknown ops are
// treated as permanent failures so the release is not silently misvalidated.
func TestValidationPod_UnknownOpErrors(t *testing.T) {
	c := testBuilder()
	p := validationParams()
	p.ValidationOp = "bogus_op"

	err := legErr(c, validationLeg, p)
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
}

// A dbt node's validation runs the node's compiled SQL as dbt wrote it. The
// worker stages the file, the plan's one required input, in the candidate
// folder, named by the stamp name the worker stamped it under when the
// release's compile staged it out; the runtime container reads it there, read-only, with the
// table list it points at the candidate schema, and holds no storage keys.
func TestValidationPod_StagesTheNodesCompiledSQLForTheRuntime(t *testing.T) {
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("JOB_S3_SECRET_NAME", "continuo-job-s3")
	for _, op := range []pkg_model.ValidationOp{pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds} {
		p := validationParams()
		p.ValidationOp = string(op)

		plan, err := validationPod(p)
		require.NoError(t, err, op)
		r := plan.pod.recipe()

		assert.Empty(t, initsOf(r), "the worker's stage-in step stages the file, not a container of the recipe")
		assert.Equal(t, []recipe.File{{ID: "candidate", Scratch: "candidate", Name: "compiled.sql",
			StampName: recipe.StampName{Release: "rel123", Path: "service-1/compiled/model.service_1.orders.sql"}}}, plan.inputs,
			"%s: the worker serves the file once it matches the stamp it made of it as the release's compile staged it out", op)
		assert.Equal(t, p.CandidateArtifactURI, plan.files["candidate"].Location, op)

		main := containerNamed(t, r, "dbt-job")
		assert.Equal(t, "ghcr.io/carolsimone/continuo-python-runtime-postgres:v0.18.0", main.Image, op)
		env := envMap(main.Env)
		assert.Equal(t, "/candidate/compiled.sql", env["CANDIDATE_SQL_PATH"], op)
		assert.JSONEq(t, `[["analytics","stg_orders"]]`, env["CANDIDATE_TABLES"], op)
		for _, gone := range []string{"CANDIDATE_SQL_URI", "CANDIDATE_SPEC_PATH", "S3_ENDPOINT_URL", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
			assert.False(t, setsEnv(main, gone), "%s: %s", op, gone)
		}
		read, ok := mountAt(main, "/candidate")
		require.True(t, ok, op)
		assert.True(t, read.ReadOnly, op)
		assert.Equal(t, "candidate", read.Scratch, op)
	}
}

// A node whose upstreams have no table in the candidate schema still gets the
// list: an empty one, which the runtime requires.
func TestValidationPod_GivesAnEmptyTableList(t *testing.T) {
	p := validationParams()
	p.CandidateTables = nil

	r, err := validationRecipe(p)
	require.NoError(t, err)

	assert.Equal(t, "[]", envMap(containerNamed(t, r, "dbt-job").Env)["CANDIDATE_TABLES"])
}

// A Python node's validation reads its spec from the candidate folder too,
// which the worker stages. Only a python-csv node's runtime container keeps
// storage keys, by Secret and key: it reads its CSV file's header.
func TestValidationPod_StagesAPythonNodesSpec(t *testing.T) {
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

		plan, err := validationPod(p)
		require.NoError(t, err, tc.nodeType)
		r := plan.pod.recipe()

		assert.Equal(t, []recipe.File{{ID: "candidate", Scratch: "candidate", Name: "spec.json"}}, plan.inputs, tc.nodeType)
		assert.Equal(t, p.CandidateArtifactURI, plan.files["candidate"].Location, tc.nodeType)

		main := containerNamed(t, r, "dbt-job")
		env := envMap(main.Env)
		assert.Equal(t, "/candidate/spec.json", env["CANDIDATE_SPEC_PATH"], tc.nodeType)
		assert.JSONEq(t, `[["analytics","stg_orders"]]`, env["CANDIDATE_TABLES"], tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SPEC_URI", tc.nodeType)
		assert.NotContains(t, env, "CANDIDATE_SQL_PATH", tc.nodeType)
		_, hasKey := secretKeyFor(main, "AWS_ACCESS_KEY_ID")
		assert.Equal(t, tc.keys, hasKey, tc.nodeType)
		assert.NotContains(t, env, "AWS_ACCESS_KEY_ID", "%s: a key is never a plain value", tc.nodeType)
	}
}

// A build from production reads no file: it has no init container and names
// no input.
func TestValidationPod_BuildFromProdStagesNothing(t *testing.T) {
	p := validationParams()
	p.ValidationOp = string(pkg_model.ValidationOpBuildFromProd)
	p.ProdSchema = "analytics"

	plan, err := validationPod(p)
	require.NoError(t, err)

	r := plan.pod.recipe()
	assert.Empty(t, initsOf(r))
	assert.Empty(t, plan.inputs)
	assert.NotContains(t, envMap(r.Main().Env), "CANDIDATE_TABLES")
}

// A dbt node whose release's topology names no compiled SQL (a release a
// topology-controller without the manifest ids parsed) can never be validated:
// it fails permanently with a message that says to submit the release again.
func TestValidationPod_ADbtNodeWithNoCompiledSQLSaysToSubmitTheReleaseAgain(t *testing.T) {
	for _, op := range []pkg_model.ValidationOp{pkg_model.ValidationOpBuildFromSQL, pkg_model.ValidationOpCheckBinds} {
		p := validationParams()
		p.ValidationOp = string(op)
		p.CandidateArtifactURI = ""

		_, err := validationPod(p)

		require.ErrorIs(t, err, events.ErrPermanent, op)
		assert.Contains(t, err.Error(), "submit the release again", op)
	}
}
