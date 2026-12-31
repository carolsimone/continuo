package recipes

import (
	"testing"

	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recipeKinds builds the recipe, containers and scratch folders, of every
// Job kind the worker runs for execution-controller, with every storage
// setting of execution-controller's own present, so a container that took
// one from it would carry it.
func recipeKinds(t *testing.T) map[string]recipe.Recipe {
	t.Helper()
	t.Setenv("VALIDATION_IMAGE", "ghcr.io/x/continuo-python-runtime-postgres:test")
	t.Setenv("S3_BUCKET", "continuo-artifacts")
	t.Setenv("S3_ENDPOINT_URL", "http://minio:9000")
	t.Setenv("AWS_DEFAULT_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "plain-access-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "plain-secret-key")
	t.Setenv("CONTINUO_DBT_IMAGE", "ghcr.io/carolsimone/continuo-dbt:v1.2.3")

	recipes := map[string]recipe.Recipe{}
	add := func(kind string, r recipe.Recipe, err error) {
		t.Helper()
		require.NoError(t, err, kind)
		recipes[kind] = r
	}

	dbt := taskParamsOf(attemptSpec(pkg_model.NodeTypeDbtModel, "v42"), pkg_model.NodeTypeDbtModel)
	r, err := dbtTaskRecipe(dbt, pkg_model.NodeTypeDbtModel.Command(dbt.TableName), "/project/target/partial_parse.msgpack")
	add("task dbt", r, err)

	seedCmd := []string{"dbt", "seed", "--select", "seed_fx_rates_eur"}
	for _, mode := range []seedreload.DependentsCheckMode{seedreload.CheckMode, seedreload.ReportMode} {
		r, err = dbtTaskRecipe(seedLoadParams(mode), seedCmd, "/project/target/partial_parse.msgpack")
		add("task dbt seed, dependents check in "+string(mode)+" mode", r, err)
	}
	r, err = dbtTaskRecipe(overridingSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	add("task dbt seed, full refresh that overrides +full_refresh: false", r, err)
	r, err = dbtTaskRecipe(trinoSeedParams(), seedCmd, "/project/target/partial_parse.msgpack")
	add("task dbt seed, seed load macro", r, err)

	r, err = pythonTaskRecipe(pythonParams())
	add("task python-node", r, err)
	r, err = pythonTaskRecipe(csvParams())
	add("task python-csv", r, err)

	for _, op := range pkg_model.ValidationOps() {
		p := validationParams()
		p.ValidationOp = string(op)
		if op == pkg_model.ValidationOpCheckSeed {
			p.NodeType = pkg_model.NodeTypeDbtSeed
			p.CandidateArtifactURI = "s3://continuo-artifacts/tenants/default/seed-checks/rel123/service-1/seed.service_1.orders.json"
		}
		r, err = validationRecipe(p)
		add("validation "+string(op), r, err)
	}

	for name, node := range map[string]pkg_model.NodeType{"model": pkg_model.NodeTypeDbtModel, "snapshot": pkg_model.NodeTypeDbtSnapshot} {
		emptyRun := validationParams()
		emptyRun.NodeType = node
		emptyRun.ManifestUniqueID, emptyRun.OriginalFilePath = name+".service_1.orders", name+"s/orders.sql"
		r, err = emptyRunRecipe(emptyRun, node.Command("orders"), "/project/target/partial_parse.msgpack")
		add("empty run of a "+name, r, err)
		emptyRun.SourceOverlayURI, emptyRun.Fix, emptyRun.ChangedByFix = "s3://continuo-artifacts/overlay.tar.gz", true, true
		r, err = emptyRunRecipe(emptyRun, node.Command("orders"), "/project/target/partial_parse.msgpack")
		add("empty run of a "+name+" in a fix's release check", r, err)
	}

	seedBuild := seedOverlayParams()
	seedBuild.DependentsCheck = &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
		Relation: "analytics.fx"}
	r, err = seedBuildRecipe(seedBuild, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	add("seed-build of a fix's release check", r, err)
	seedBuild.SourceOverlayURI = ""
	r, err = seedBuildRecipe(seedBuild, []string{"dbt", "seed", "--select", "fx"}, "/project/target/partial_parse.msgpack")
	add("seed-build", r, err)

	compile := legParams{
		ProjectName:         "core",
		ImageTag:            "abc123",
		ReleaseID:           "rel-1",
		ManifestS3URI:       "s3://continuo/tenants/default/projects/core/rel-1/manifest.json",
		CandidateSchema:     "_candidate_rel1",
		ParseProdS3URI:      "s3://continuo/core/rel-1/parse/prod.msgpack",
		ParseCandidateS3URI: "s3://continuo/core/rel-1/parse/candidate.msgpack",
		SourceOverlayURI:    "s3://continuo/core/rel-1/source-overlay.tar.gz",
	}
	r, err = compileRecipe(compile, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	add("compile of a fix's release check", r, err)
	compile.SourceOverlayURI = ""
	r, err = compileRecipe(compile, []string{"dbt", "compile"}, []string{"dbt", "parse"})
	add("compile", r, err)

	p, err := schemaJobPod(ensureSchemaOp, "_candidate_rel1")
	add("schema Job", p.recipe(), err)

	p, err = dropPod("analytics", "seed_fx_rates_eur", []string{"reporting.fx_rates_view"})
	add("drop dependents", p.recipe(), err)
	return recipes
}

// No container of any recipe carries a credential as a plain value: a Job
// object is readable by anyone who can read Jobs, so a storage key reaches a
// container only as a key of a Secret.
func TestRecipeContainersCarryNoPlainCredentials(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		t.Run(kind, func(t *testing.T) {
			for _, c := range r.Containers {
				for _, e := range c.Env {
					assert.NotContains(t, pkgconfig.CredentialVars, e.Name, "container %s carries %s as a plain value", c.Name, e.Name)
				}
			}
		})
	}
}

// No recipe holds a storage address or a storage key: a python-csv node's
// container names the csv_source role, which the worker maps to the store's
// keys, endpoint and region, so a team's CSVs may live in a store other than
// continuo's, and execution-controller's own storage settings reach no Job.
func TestNoRecipeHoldsAStorageAddressOrAKey(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		for _, c := range r.Containers {
			for _, name := range []string{"S3_ENDPOINT_URL", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"} {
				assert.NotContains(t, envMap(c.Env), name, "%s: container %s", kind, c.Name)
			}
		}
	}
}

// Every recipe of every kind is one the worker can follow.
func TestEveryRecipeKindIsOneTheWorkerCanFollow(t *testing.T) {
	for kind, r := range recipeKinds(t) {
		r.Job = recipe.Job{Name: "job", Kind: recipe.KindTask, Project: "core", StartTimeoutSeconds: 1, DeadlineSeconds: 1}
		assert.NoError(t, r.Check(), kind)
	}
}
