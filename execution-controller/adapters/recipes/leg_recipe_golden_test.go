package recipes

import (
	"slices"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// goldenLegRelease is the release of the leg golden files, and the folder of
// its manifest.
const (
	goldenLegRelease = "rel-669e6eb5"
	goldenLegFolder  = "s3://continuo-artifacts/tenants/default/projects/sales/rel-669e6eb5"
)

// goldenValidation is the request of the validation golden files: a dbt
// model of the release, built from its compiled SQL in the candidate schema.
func goldenValidation(t *testing.T) deploy.ValidationJobSpec {
	goldenDbtRun(t)
	return deploy.ValidationJobSpec{
		TenantID: "default",
		JobName:  "validate-sales-fct-orders-669e6eb5", ReleaseID: goldenLegRelease, NodeID: "sales.analytics.fct_orders",
		ProjectName: "sales", ReleaseProject: "sales", SchemaName: "analytics", TableName: "fct_orders", NodeType: "dbt-model",
		ImageTag: "v42", CandidateSchema: "_candidate_e2e_rel_669e6eb5",
		CandidateArtifactURI: goldenLegFolder + "/compiled/model.sales.fct_orders.sql",
		CandidateTables:      [][2]string{{"analytics", "stg_orders"}},
		ValidationOp:         "build_from_sql",
	}
}

// goldenEmptyRun is the request of the golden files of an empty run: the dbt
// model of goldenValidation, built with no rows by the project's own dbt, for a
// worker that runs the empty SQL step. Its dbt name, which --select takes, is
// not its table's, which its alias names.
func goldenEmptyRun(t *testing.T) deploy.ValidationJobSpec {
	s := goldenValidation(t)
	s.TableName, s.DbtName = "fct_orders", "orders_fact"
	s.ManifestUniqueID, s.OriginalFilePath = "model.sales.orders_fact", "models/marts/orders_fact.sql"
	s.ImageDigest = "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"
	s.WorkerProtocol = workerprotocol.EmptyRunVersion
	return s
}

// goldenSnapshotRun is goldenEmptyRun of a snapshot.
func goldenSnapshotRun(t *testing.T) deploy.ValidationJobSpec {
	s := goldenEmptyRun(t)
	s.JobName, s.NodeID, s.NodeType = "validate-sales-orders-hist-669e6eb5", "sales.history.orders_hist", "dbt-snapshot"
	s.SchemaName, s.TableName, s.DbtName = "history", "orders_hist", "orders_hist"
	s.ManifestUniqueID, s.OriginalFilePath = "snapshot.sales.orders_hist", "snapshots/orders_hist.sql"
	s.CandidateArtifactURI = goldenLegFolder + "/compiled/snapshot.sales.orders_hist.sql"
	return s
}

// goldenSeedBuild is the request of the seed-build golden files: the seed
// analytics.fx_rates loaded into the candidate schema, its dependents checked
// against production in report mode.
func goldenSeedBuild(t *testing.T) deploy.ValidationJobSpec {
	goldenDbtRun(t)
	return deploy.ValidationJobSpec{
		TenantID: "default",
		JobName:  "seed-build-sales-fx-rates-669e6eb5", ReleaseID: goldenLegRelease, NodeID: "sales.analytics.fx_rates",
		ProjectName: "sales", ReleaseProject: "sales", SchemaName: "analytics", TableName: "fx_rates", NodeType: "dbt-seed",
		ImageTag: "v42", ImageDigest: "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
		CandidateSchema: "_candidate_e2e_rel_669e6eb5",
		DependentsCheck: &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
			Relation: "analytics.fx_rates", Allowed: []string{"analytics.fx_rates_eur"}},
	}
}

// goldenCompile is the request of the compile golden files: the project's
// compile with the parse export of both contexts.
func goldenCompile(t *testing.T) deploy.ValidationJobSpec {
	goldenDbtRun(t)
	return deploy.ValidationJobSpec{
		TenantID: "default",
		JobName:  "compile-sales-669e6eb5", ReleaseID: goldenLegRelease, NodeID: "sales", ProjectName: "sales", ReleaseProject: "sales",
		ImageTag: "v42", ImageDigest: "sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1",
		CandidateSchema:     "_candidate_e2e_rel_669e6eb5",
		ManifestS3URI:       goldenLegFolder + "/manifest.json",
		ParseProdS3URI:      "s3://continuo-artifacts/tenants/default/projects/sales/parse-cache/sha256-4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1/partial_parse.msgpack",
		ParseCandidateS3URI: goldenLegFolder + "/partial_parse.candidate.msgpack",
	}
}

// goldenFixOverlay is where a fix's overlay of the golden release is kept.
const goldenFixOverlay = "s3://continuo-artifacts/sales/rel-669e6eb5/source-overlay.tar.gz"

// goldenLegs are the requests of the leg golden files, one for each shape of
// a release check leg's Job, by the name of their golden files.
var goldenLegs = []struct {
	name string
	mode model.Mode
	spec func(*testing.T) deploy.ValidationJobSpec
}{
	// A worker of protocol 20 gets a dbt node's validation that the runtime does
	// alone, from the node's compiled SQL.
	{"validation-dbt", model.ModeValidation, goldenValidation},
	// The project's own dbt builds a changed model with no rows, with the memory
	// the model asks for.
	{"empty-run-model", model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenEmptyRun(t)
		s.Asked = pkgmodel.JobAmounts{MemoryBytes: 2 << 30}
		return s
	}},
	// A changed snapshot starts from an empty copy of production's table.
	{"empty-run-snapshot", model.ModeValidation, goldenSnapshotRun},
	// A model a fix changed is built from the project with the fix's overlay laid
	// over it, with the project's verify login.
	{"empty-run-fix", model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenEmptyRun(t)
		s.SourceOverlayURI, s.Fix, s.ChangedByFix = goldenFixOverlay, true, true
		return s
	}},
	// A Python node's validation reads its spec; a python-csv node's runtime
	// also reads its CSV file's header, with the Job storage keys.
	{"validation-python-csv", model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenValidation(t)
		s.JobName, s.NodeID, s.TableName, s.NodeType = "validate-sales-fx-csv-669e6eb5", "sales.analytics.fx_csv", "fx_csv", "python-csv"
		s.ValidationOp, s.CandidateArtifactURI = "build_from_columns", "s3://continuo-artifacts/candidate-sql/rel-669e6eb5/fx_csv.json"
		return s
	}},
	// An unchanged upstream is built from production: it reads no file.
	{"validation-from-prod", model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenValidation(t)
		s.JobName, s.NodeID, s.TableName = "validate-sales-stg-orders-669e6eb5", "sales.analytics.stg_orders", "stg_orders"
		s.ValidationOp, s.ProdSchema, s.CandidateArtifactURI, s.CandidateTables = "build_from_prod", "analytics", "", nil
		return s
	}},
	// A changed seed's check reads the seed's check file the release's compile
	// copied, and confirms its candidate table is empty.
	{"validation-seed-check", model.ModeValidation, goldenSeedCheck},
	// A seed that asks for memory gets it for its build too.
	{"seed-build", model.ModeSeedBuild, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenSeedBuild(t)
		s.Asked = pkgmodel.JobAmounts{MemoryBytes: 2 << 30}
		return s
	}},
	// A fix's seed build loads the seed the fix proposes, from a copy of the
	// project with the fix's overlay laid over it.
	{"seed-build-fix", model.ModeSeedBuild, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenSeedBuild(t)
		s.SourceOverlayURI, s.Fix, s.ChangedByFix = goldenFixOverlay, true, true
		return s
	}},
	// A project's table check asks which of its tables production holds, with
	// the project's own login; it builds nothing and reads no file.
	{"table-check", model.ModeTableCheck, func(t *testing.T) deploy.ValidationJobSpec {
		goldenDbtRun(t)
		return deploy.ValidationJobSpec{
			TenantID: "default",
			JobName:  "validate-rel-669e6eb5-table-check-sales-1a2b3c4d", ReleaseID: goldenLegRelease, NodeID: "sales",
			ProjectName: "sales", ReleaseProject: "core",
			Tables: []string{"analytics.fx_rates", "analytics.fx_rates_latest"},
		}
	}},
	{"compile", model.ModeCompile, goldenCompile},
	{"compile-fix", model.ModeCompile, func(t *testing.T) deploy.ValidationJobSpec {
		s := goldenCompile(t)
		s.SourceOverlayURI, s.Fix = goldenFixOverlay, true
		return s
	}},
}

// The recipe of each shape of a release check leg's Job is its golden recipe,
// which the worker turns into a Job.
func TestTheRecipeOfEachLegIsItsGoldenRecipe(t *testing.T) {
	for _, c := range goldenLegs {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
			require.NoError(t, err)
			require.NoError(t, plan.Recipe.Check(), "the worker can follow the recipe")
			require.NoError(t, plan.Check(), "every file the recipe names has its place")
			raw, err := recipe.Encode(plan.Recipe)
			require.NoError(t, err)
			compareGolden(t, c.name+".recipe.json", raw)
		})
	}
}

// Each leg keeps its files where the leg's request says, and only
// execution-controller knows that: the recipe names them by id. The compiled
// code of a compile is one archive, whose members are kept each as an object
// of its own in the folder beside the manifest.
func TestEachLegKeepsItsFilesWhereItsRequestSays(t *testing.T) {
	cases := map[string]map[string]workerconn.FilePlace{
		"validation-dbt": {model.CandidateInput: {Location: goldenLegFolder + "/compiled/model.sales.fct_orders.sql"}},
		"validation-python-csv": {model.CandidateInput: {
			Location: "s3://continuo-artifacts/candidate-sql/rel-669e6eb5/fx_csv.json"}},
		"validation-from-prod": nil,
		"empty-run-model": {
			model.CandidateInput:  {Location: goldenLegFolder + "/compiled/model.sales.fct_orders.sql"},
			model.ParseCacheInput: {Location: goldenLegFolder + "/partial_parse.candidate.msgpack"},
		},
		"empty-run-fix": {
			model.CandidateInput:  {Location: goldenLegFolder + "/compiled/model.sales.fct_orders.sql"},
			model.ParseCacheInput: {Location: goldenLegFolder + "/partial_parse.candidate.msgpack"},
			model.OverlayInput:    {Location: goldenFixOverlay},
		},
		"validation-seed-check": {model.CandidateInput: {
			Location: "s3://continuo-artifacts/tenants/default/seed-checks/rel-669e6eb5/sales/seed.sales.fx_rates.json"}},
		"table-check": nil,
		"seed-build": {model.ParseCacheInput: {
			Location: "s3://continuo-artifacts/tenants/default/projects/sales/rel-669e6eb5/partial_parse.candidate.msgpack"}},
		"seed-build-fix": {
			model.ParseCacheInput: {Location: "s3://continuo-artifacts/tenants/default/projects/sales/rel-669e6eb5/partial_parse.candidate.msgpack"},
			model.OverlayInput:    {Location: goldenFixOverlay},
		},
		"compile": {
			model.ManifestOutput:            {Location: goldenLegFolder + "/manifest.json", Output: true},
			model.CompiledCodeOutput:        {Location: goldenLegFolder + "/compiled/", Output: true, Folder: true},
			model.CompileExtrasOutput:       {Location: goldenLegFolder + "/compile-extras.json", Output: true},
			model.SeedChecksOutput:          {Location: "s3://continuo-artifacts/tenants/default/seed-checks/rel-669e6eb5/sales/", Output: true, Folder: true},
			model.ParseCacheProdOutput:      {Location: goldenCompile(t).ParseProdS3URI, Output: true},
			model.ParseCacheCandidateOutput: {Location: goldenLegFolder + "/partial_parse.candidate.msgpack", Output: true},
		},
	}
	for _, c := range goldenLegs {
		want, ok := cases[c.name]
		if !ok {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
			require.NoError(t, err)
			if want == nil {
				assert.Empty(t, plan.Files)
				return
			}
			assert.Equal(t, want, plan.Files)
		})
	}
}

// Each file a Job of the worker's cluster produces is stamped under the name
// the recipes that read it name: the compile's parse cache of the project's
// image under the name a dbt task of that image reads it by, its candidate
// parse cache under the name the release's seed builds read it by, and each
// member of its compiled code archive under the name the node's validation
// reads its compiled SQL by. A file continuo's side wrote, a Python node's
// spec or a fix's overlay, names no stamp. The legs that lay a fix's code over
// the project, its compile, seed build and empty run, are marked as running a
// fix's code;
// no other leg is.
func TestEachFileIsStampedUnderTheNameItsReadersName(t *testing.T) {
	plans := map[string]workerconn.RunPlan{}
	for _, c := range goldenLegs {
		plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
		require.NoError(t, err)
		plans[c.name] = plan
		assert.Equal(t, c.name == "seed-build-fix" || c.name == "compile-fix" || c.name == "empty-run-fix", plan.Recipe.Job.Fix, c.name)
	}
	files := func(list []recipe.File) map[string]recipe.File {
		out := map[string]recipe.File{}
		for _, f := range list {
			out[f.ID] = f
		}
		return out
	}
	compiled := files(plans["compile"].Recipe.Outputs)
	assert.Equal(t, recipe.StampName{Release: goldenLegRelease, Path: "sales/manifest.json"}, compiled[model.ManifestOutput].StampName)
	assert.False(t, compiled[model.CompileExtrasOutput].StampName.Named(),
		"the compile extras, which a container with no role writes, are handed over with no stamp")
	assert.False(t, compiled[model.SeedChecksOutput].StampName.Named(),
		"the seed checks, which a container with no role writes, are handed over with no stamp")
	assert.True(t, compiled[model.SeedChecksOutput].Archive, "the seed checks are kept member by member")
	assert.Equal(t, recipe.StampName{Release: goldenLegRelease, Path: "sales/compiled"}, compiled[model.CompiledCodeOutput].StampName)
	assert.True(t, compiled[model.CompiledCodeOutput].Archive, "the compiled code is stamped member by member")
	assert.Equal(t, recipe.StampName{Release: goldenLegRelease, Path: "sales/partial_parse.candidate.msgpack"},
		compiled[model.ParseCacheCandidateOutput].StampName)

	validation := files(plans["validation-dbt"].Recipe.Inputs)
	assert.Equal(t, compiled[model.CompiledCodeOutput].StampName.Member("model.sales.fct_orders.sql"), validation[model.CandidateInput].StampName)
	assert.Equal(t, compiled[model.ParseCacheCandidateOutput].StampName,
		files(plans["seed-build"].Recipe.Inputs)[model.ParseCacheInput].StampName)
	emptyRun := files(plans["empty-run-model"].Recipe.Inputs)
	assert.Equal(t, validation[model.CandidateInput].StampName, emptyRun[model.CandidateInput].StampName)
	assert.Equal(t, compiled[model.ParseCacheCandidateOutput].StampName, emptyRun[model.ParseCacheInput].StampName)

	task, err := goldenBuilder().TaskRecipe(goldenDbtRun(t))
	require.NoError(t, err)
	assert.Equal(t, compiled[model.ParseCacheProdOutput].StampName, task.Recipe.Inputs[0].StampName,
		"a dbt task reads the parse cache of its image under the name the compile stamped it")
	assert.Empty(t, compiled[model.ParseCacheProdOutput].StampName.Release, "the parse cache of an image belongs to no one release")

	assert.False(t, files(plans["validation-python-csv"].Recipe.Inputs)[model.CandidateInput].StampName.Named(),
		"a Python node's spec is written on continuo's side")
	assert.False(t, files(plans["validation-seed-check"].Recipe.Inputs)[model.CandidateInput].StampName.Named(),
		"a seed's check file, which a container with no role wrote, continuo's runtime reads only as data")
	assert.False(t, files(plans["seed-build-fix"].Recipe.Inputs)[model.OverlayInput].StampName.Named(),
		"a fix's overlay is written on continuo's side")
}

// A validation of a node of a project the release does not compile reads the
// compiled SQL of the release that last compiled it, and names it under that
// release, as that compile stamped it. A place of another shape fails the leg:
// an input continuo's runtime reads with no stamp name would go unchecked.
func TestAValidationNamesTheCompiledSQLAfterTheReleaseThatCompiledIt(t *testing.T) {
	spec := goldenValidation(t)
	spec.ProjectName = "finance"
	spec.CandidateArtifactURI = "s3://continuo-artifacts/tenants/default/projects/finance/rel-41/compiled/model.finance.fct_revenue.sql"
	plan, err := goldenBuilder().LegRecipe(model.ModeValidation, spec)
	require.NoError(t, err)
	require.Len(t, plan.Recipe.Inputs, 1)
	assert.Equal(t, recipe.StampName{Release: "rel-41", Path: "finance/compiled/model.finance.fct_revenue.sql"},
		plan.Recipe.Inputs[0].StampName, "named after rel-41, not the validating release")

	spec.CandidateArtifactURI = "s3://continuo-artifacts/finance/model.finance.fct_revenue.sql"
	_, err = goldenBuilder().LegRecipe(model.ModeValidation, spec)
	require.Error(t, err)
}

// A fix's compile keeps no production parse cache, whatever place its
// request names: dbt parses the fix's overlay, code no person has reviewed,
// and every dbt task of the image reads the production parse cache with the
// warehouse login. Its candidate parse cache, which only the fix's own
// release check reads, is kept as any compile's.
func TestAFixsCompileKeepsNoProductionParseCache(t *testing.T) {
	spec := goldenCompile(t)
	spec.SourceOverlayURI = goldenFixOverlay
	require.NotEmpty(t, spec.ParseProdS3URI, "the request names a place for it")
	plan, err := goldenBuilder().LegRecipe(model.ModeCompile, spec)
	require.NoError(t, err)
	for _, out := range plan.Recipe.Outputs {
		assert.NotEqual(t, model.ParseCacheProdOutput, out.ID)
	}
	assert.NotContains(t, plan.Files, model.ParseCacheProdOutput)
	assert.Contains(t, plan.Files, model.ParseCacheCandidateOutput)
	assert.True(t, plan.Recipe.Job.Fix)
}

// Without a bucket the seed build names no parse cache: dbt parses the
// project in full.
func TestASeedBuildNamesNoParseCacheWithoutABucket(t *testing.T) {
	spec := goldenSeedBuild(t)
	t.Setenv("S3_BUCKET", "")
	plan, err := goldenBuilder().LegRecipe(model.ModeSeedBuild, spec)
	require.NoError(t, err)
	assert.Empty(t, plan.Recipe.Inputs)
	assert.Empty(t, plan.Files)
}

// No container of any leg's recipe holds a storage key or names a storage
// address: the worker stages every file, and a python-csv node's validation,
// whose runtime reads its own CSV source's header, names the csv_source role,
// which the worker maps to the store's keys, endpoint and region.
func TestNoLegRecipeHoldsStorageKeys(t *testing.T) {
	for _, c := range goldenLegs {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
			require.NoError(t, err)
			for _, ctr := range plan.Recipe.Containers {
				for _, e := range ctr.Env {
					assert.NotContains(t, []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "S3_ENDPOINT_URL", "AWS_DEFAULT_REGION"},
						e.Name, "container %s", ctr.Name)
					assert.NotContains(t, e.Value, "s3://", "container %s names a storage address in %s", ctr.Name, e.Name)
				}
				csvSource := c.name == "validation-python-csv" && ctr.Name == "dbt-job"
				assert.Equal(t, csvSource, slices.Contains(ctr.Roles, csvSourceRole), "container %s", ctr.Name)
			}
		})
	}
}

// A leg's Job carries the labels the e2e tests and operators select it by,
// each a label Kubernetes accepts; its time limits are the start timeout and
// the start timeout plus the leg's timeout.
func TestALegsJobCarriesItsLabelsAndTimeLimits(t *testing.T) {
	for _, c := range goldenLegs {
		t.Run(c.name, func(t *testing.T) {
			plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
			require.NoError(t, err)
			job := plan.Recipe.Job
			assert.Equal(t, "dbt-job", job.Labels["app"])
			assert.Equal(t, string(c.mode), job.Labels["mode"])
			assert.Equal(t, goldenLegRelease, job.Labels["release-id"])
			assert.Equal(t, c.spec(t).ProjectName, job.Labels["project_name"], "the project whose node or tables the Job is for")
			assertLabelsAreKubernetesLabels(t, job.Labels, c.name)
			assert.NotContains(t, job.Labels, recipe.WorkerLabel, "the worker sets its own label")
			assert.Equal(t, uint32(15*60), job.StartTimeoutSeconds)
			assert.Equal(t, uint32(45*60), job.DeadlineSeconds)
			assert.True(t, job.StopOnStartError)
		})
	}
}

// A dbt test's node name, long and dotted, becomes a valid label value; the
// runtime still gets it whole.
func TestALongTableNameIsAValidLabelOfTheLegsJob(t *testing.T) {
	s := goldenValidation(t)
	s.ValidationOp, s.NodeType = "check_binds", "dbt-test"
	s.TableName = "accepted_values_orders_status__placed__shipped__delivered__cancelled__returned__" +
		"refunded__on_hold__backordered__partially_shipped"
	plan, err := goldenBuilder().LegRecipe(model.ModeValidation, s)
	require.NoError(t, err)
	assert.True(t, isLabelValue(plan.Recipe.Job.Labels["table_name"]), plan.Recipe.Job.Labels["table_name"])
	assert.Contains(t, plan.Recipe.Main().Env, recipe.EnvVar{Name: "TABLE_NAME", Value: s.TableName})
}

// A request whose Job cannot run is refused for good, before any recipe: a
// node type the vocabulary does not declare, a validation op nobody knows, a
// changed node with no compiled SQL, an install with no validation image, a
// request that names no project for its Job (a node of no project, or one the
// fix changed, with no releasing project), a team image with no tag, and a
// mode that is no leg.
func TestLegRecipeRefusesARequestWhoseJobCannotRun(t *testing.T) {
	cases := map[string]struct {
		mode   model.Mode
		spec   func(*testing.T) deploy.ValidationJobSpec
		before func(*testing.T)
	}{
		"unknown node type": {model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenValidation(t)
			s.NodeType = "dbt-macro"
			return s
		}, nil},
		"unknown op": {model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenValidation(t)
			s.ValidationOp = "bogus_op"
			return s
		}, nil},
		"no compiled SQL": {model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenValidation(t)
			s.CandidateArtifactURI = ""
			return s
		}, nil},
		"no validation image": {model.ModeValidation, goldenValidation, func(t *testing.T) { t.Setenv("VALIDATION_IMAGE", "") }},
		"no project": {model.ModeSeedBuild, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenSeedBuild(t)
			s.ProjectName, s.ReleaseProject = "", ""
			return s
		}, nil},
		"a node the fix changed, with no releasing project": {model.ModeValidation, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenValidation(t)
			s.Fix, s.ChangedByFix, s.ReleaseProject = true, true, ""
			return s
		}, nil},
		"no image tag": {model.ModeCompile, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenCompile(t)
			s.ImageTag = ""
			return s
		}, nil},
		"no manifest": {model.ModeCompile, func(t *testing.T) deploy.ValidationJobSpec {
			s := goldenCompile(t)
			s.ManifestS3URI = "s3://continuo-artifacts/sales/rel-669e6eb5/other.json"
			return s
		}, nil},
		"not a leg": {model.ModeProduction, goldenValidation, nil},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spec := c.spec(t)
			if c.before != nil {
				c.before(t)
			}
			_, err := goldenBuilder().LegRecipe(c.mode, spec)
			require.ErrorIs(t, err, pkgevents.ErrPermanent)
		})
	}
}

// A table check's Job runs the validation image's tables_exist op with the
// login of the project whose tables it asks about, never the releasing
// project's, and the tables as one JSON list.
func TestATableChecksJobAsksWithItsProjectsLogin(t *testing.T) {
	for _, c := range goldenLegs {
		if c.name != "table-check" {
			continue
		}
		plan, err := goldenBuilder().LegRecipe(c.mode, c.spec(t))
		require.NoError(t, err)
		assert.Equal(t, "sales", plan.Recipe.Job.Project, "the owner's project, not the releasing project core")
		assert.Equal(t, recipe.KindValidation, plan.Recipe.Job.Kind)
		assert.Equal(t, []string{recipe.MaskSetupContainer, "dbt-job"}, containerNames(plan.Recipe.Containers))
		main := plan.Recipe.Main()
		env := map[string]string{}
		for _, e := range main.Env {
			env[e.Name] = e.Value
		}
		assert.Equal(t, "tables_exist", env["VALIDATION_OP"])
		assert.Equal(t, `["analytics.fx_rates","analytics.fx_rates_latest"]`, env["TABLES"])
		assert.Equal(t, "sales", env["NODE_ID"])
		assert.NotContains(t, env, "DBT_TARGET_SCHEMA", "a table check names no candidate schema")
		assert.Equal(t, []recipe.Role{warehouseRole}, main.Roles)
	}
}

// In a fix's release check, the seed build of another project (a seed that
// production lacks) lays no overlay and runs no fix's code: its Job signs in
// with its own project's warehouse login, as its production load does. The
// seed build of the project the fix changes lays the overlay and signs in with
// that project's verify login.
func TestAFixsSeedBuildRunsTheFixsLoginOnlyWithTheFixsOverlay(t *testing.T) {
	other := goldenSeedBuild(t)
	other.ProjectName, other.Fix = "finance", true
	plan, err := goldenBuilder().LegRecipe(model.ModeSeedBuild, other)
	require.NoError(t, err)
	assert.Equal(t, "finance", plan.Recipe.Job.Project)
	assert.False(t, plan.Recipe.Job.Fix)
	for _, c := range plan.Recipe.Containers {
		assert.NotContains(t, c.Roles, recipe.Role{Name: pkgmodel.SecretRoleWarehouseVerify}, "container %s", c.Name)
	}

	changed := goldenSeedBuild(t)
	changed.Fix, changed.ChangedByFix, changed.SourceOverlayURI = true, true, goldenFixOverlay
	plan, err = goldenBuilder().LegRecipe(model.ModeSeedBuild, changed)
	require.NoError(t, err)
	assert.Equal(t, "sales", plan.Recipe.Job.Project)
	var verify bool
	for _, c := range plan.Recipe.Containers {
		verify = verify || slices.Contains(c.Roles, recipe.Role{Name: pkgmodel.SecretRoleWarehouseVerify})
	}
	assert.True(t, verify, "the seed the fix changed loads with the verify login")
}

// In a fix's release check the project's candidate parse cache was written
// by the fix's compile, from the fix's code. The seed build of another project
// runs with that project's warehouse login, so its Job never reads that cache
// (dbt parses the project itself); the seed build of the project the fix
// changes reads it, with the verify login.
func TestASeedBuildWithoutTheFixsOverlayReadsNoParseCacheTheFixsCompileWrote(t *testing.T) {
	other := goldenSeedBuild(t)
	other.ProjectName, other.Fix = "finance", true
	plan, err := goldenBuilder().LegRecipe(model.ModeSeedBuild, other)
	require.NoError(t, err)
	assert.NotContains(t, plan.Files, model.ParseCacheInput)
	for _, in := range plan.Recipe.Inputs {
		assert.NotEqual(t, model.ParseCacheInput, in.ID)
	}

	changed := goldenSeedBuild(t)
	changed.Fix, changed.ChangedByFix, changed.SourceOverlayURI = true, true, goldenFixOverlay
	plan, err = goldenBuilder().LegRecipe(model.ModeSeedBuild, changed)
	require.NoError(t, err)
	assert.Contains(t, plan.Files, model.ParseCacheInput)

	candidate := goldenSeedBuild(t)
	plan, err = goldenBuilder().LegRecipe(model.ModeSeedBuild, candidate)
	require.NoError(t, err)
	assert.Contains(t, plan.Files, model.ParseCacheInput, "a candidate release's seed reads its compile's parse cache")
}

// goldenSeedCheck is the golden validation spec of a changed seed's check: it
// reads the seed's check file the release's compile copied, and confirms the
// seed's candidate table is empty.
func goldenSeedCheck(t *testing.T) deploy.ValidationJobSpec {
	s := goldenValidation(t)
	s.JobName, s.NodeID, s.TableName, s.NodeType = "validate-sales-fx-rates-669e6eb5", "sales.analytics.fx_rates", "fx_rates", "dbt-seed"
	s.ValidationOp, s.CandidateTables = "check_seed", nil
	s.CandidateArtifactURI = "s3://continuo-artifacts/tenants/default/seed-checks/rel-669e6eb5/sales/seed.sales.fx_rates.json"
	return s
}
