package recipes

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/pkg/compileleg"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The roles a container of the recipes names.
var (
	ownLogin    = recipe.Role{Name: pkgmodel.SecretRoleWarehouse}
	verifyLogin = recipe.Role{Name: pkgmodel.SecretRoleWarehouseVerify}
)

// rolesOf maps each container of r that names a role to its roles.
func rolesOf(r recipe.Recipe) map[string][]recipe.Role {
	out := map[string][]recipe.Role{}
	for _, c := range r.Containers {
		if len(c.Roles) > 0 {
			out[c.Name] = c.Roles
		}
	}
	return out
}

func legRecipe(t *testing.T, mode model.Mode, spec deploy.ValidationJobSpec) recipe.Recipe {
	t.Helper()
	plan, err := goldenBuilder().LegRecipe(mode, spec)
	require.NoError(t, err)
	require.NoError(t, plan.Recipe.Check())
	return plan.Recipe
}

// A task's Job names its project, the project of the task's node, whose
// roles the worker maps; a dbt task's container runs with the project's own
// login, and so does its dependents check.
func TestATasksRecipeNamesItsProjectAndItsLogin(t *testing.T) {
	for _, c := range goldenCases {
		plan, err := goldenBuilder().TaskRecipe(c.change(goldenDbtRun(t)))
		require.NoError(t, err, c.name)
		assert.Equal(t, "sales", plan.Recipe.Job.Project, c.name)
		roles := rolesOf(plan.Recipe)
		assert.Equal(t, []recipe.Role{ownLogin}, roles["dbt-job"], c.name)
		if _, ok := roles["dependents-check"]; ok {
			assert.Equal(t, []recipe.Role{ownLogin}, roles["dependents-check"], c.name)
		}
		for name := range roles {
			assert.Contains(t, []string{"dbt-job", "dependents-check"}, name, "%s: only dbt and the check reach the warehouse", c.name)
		}
	}
}

// A Python node's container names its API Secret first, then the project's
// login, so the login wins a key both hold; a python-csv node's also names
// its CSV source, and its recipe holds no storage address: the endpoint and
// region come with the role.
func TestAPythonTasksRolesAreItsAPISecretItsLoginAndItsCSVSource(t *testing.T) {
	plan, err := goldenBuilder().TaskRecipe(goldenPythonRun(t))
	require.NoError(t, err)
	assert.Equal(t, "crm", plan.Recipe.Job.Project)
	assert.Equal(t, []recipe.Role{ownLogin}, plan.Recipe.Main().Roles, "python-node")

	api := goldenPythonRun(t)
	api.NodeType, api.SecretRef = "python-api", "continuo-api-crm"
	plan, err = goldenBuilder().TaskRecipe(api)
	require.NoError(t, err)
	assert.Equal(t, []recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-crm"}, ownLogin},
		plan.Recipe.Main().Roles, "python-api")

	csv := goldenPythonRun(t)
	csv.NodeType = "python-csv"
	plan, err = goldenBuilder().TaskRecipe(csv)
	require.NoError(t, err)
	assert.Equal(t, []recipe.Role{ownLogin, csvSourceRole}, plan.Recipe.Main().Roles, "python-csv")
	for _, e := range plan.Recipe.Main().Env {
		assert.NotContains(t, []string{"S3_ENDPOINT_URL", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}, e.Name,
			"python-csv: the store's address and keys come with the csv_source role")
	}
}

// Each Job of a release check that builds a node names the project the node
// belongs to, whose roles the worker maps: a node of another project, rebuilt
// below the change or copied from production, is built by that project's own
// login, so the releasing project's login never reads another project's
// production tables. A compile names the releasing project.
func TestEachJobOfAReleaseCheckNamesItsNodesProject(t *testing.T) {
	ofFinance := func(s deploy.ValidationJobSpec) deploy.ValidationJobSpec {
		s.ReleaseProject = "core"
		s.JobName, s.NodeID, s.ProjectName, s.TableName = "validate-core-fx-669e6eb5", "model.finance.fx", "finance", "fx"
		return s
	}
	fromProd := ofFinance(goldenValidation(t))
	fromProd.ValidationOp, fromProd.ProdSchema, fromProd.CandidateArtifactURI, fromProd.CandidateTables = "build_from_prod", "analytics", "", nil
	compile := goldenCompile(t)
	compile.ReleaseProject = "core"
	for name, c := range map[string]struct {
		mode    model.Mode
		spec    deploy.ValidationJobSpec
		project string
	}{
		"a node below the change, of another project":    {model.ModeValidation, ofFinance(goldenValidation(t)), "finance"},
		"another project's table copied from production": {model.ModeValidation, fromProd, "finance"},
		"another project's seed build":                   {model.ModeSeedBuild, ofFinance(goldenSeedBuild(t)), "finance"},
		"a compile":                                      {model.ModeCompile, compile, "core"},
	} {
		r := legRecipe(t, c.mode, c.spec)
		assert.Equal(t, c.project, r.Job.Project, name)
		for container, roles := range rolesOf(r) {
			assert.Equal(t, []recipe.Role{ownLogin}, roles, "%s: %s", name, container)
		}
	}
}

// A candidate release's legs run with the releasing project's own login: the
// compile's dbt containers, the seed build's dbt container and its
// dependents check, and each validation.
func TestACandidateReleasesLegsRunWithTheProjectsLogin(t *testing.T) {
	compile := rolesOf(legRecipe(t, model.ModeCompile, goldenCompile(t)))
	for _, name := range dbtContainersOfTheCompile() {
		assert.Equal(t, []recipe.Role{ownLogin}, compile[name], name)
	}
	assert.Len(t, compile, len(dbtContainersOfTheCompile()), "only the compile's dbt containers reach the warehouse")

	seed := rolesOf(legRecipe(t, model.ModeSeedBuild, goldenSeedBuild(t)))
	assert.Equal(t, map[string][]recipe.Role{"dbt-job": {ownLogin}, "dependents-check": {ownLogin}}, seed)

	assert.Equal(t, []recipe.Role{ownLogin}, legRecipe(t, model.ModeValidation, goldenValidation(t)).Main().Roles)
}

// In a fix's release check, the containers that run the fix's code, which no
// person has reviewed, run with the releasing project's verify login, which
// reads what the project reads and creates only in the candidate schemas: the
// compile's dbt containers, the seed build's dbt container, and the
// validation of a node the fix changed. Every other node that continuo's runtime
// builds is built by its own project's login, as in any release check: a node
// below the fix's change, of the releasing project or another, and a table
// copied from production. (empty_run_test.go holds the logins of the nodes the
// project's own dbt builds.) The seed's dependents check runs continuo's code and reads
// production with the releasing project's own login.
func TestAFixsCodeRunsWithTheVerifyLogin(t *testing.T) {
	fix := func(s deploy.ValidationJobSpec) deploy.ValidationJobSpec {
		s.Fix = true
		return s
	}
	changed := func(s deploy.ValidationJobSpec) deploy.ValidationJobSpec {
		s.Fix, s.ChangedByFix = true, true
		return s
	}
	ofFinance := func(s deploy.ValidationJobSpec) deploy.ValidationJobSpec {
		s.JobName, s.NodeID, s.ProjectName, s.TableName = "validate-sales-fx-669e6eb5", "model.finance.fx", "finance", "fx"
		return s
	}
	compile := goldenCompile(t)
	compile.SourceOverlayURI = goldenFixOverlay
	r := legRecipe(t, model.ModeCompile, fix(compile))
	assert.Equal(t, "sales", r.Job.Project)
	roles := rolesOf(r)
	for _, name := range dbtContainersOfTheCompile() {
		assert.Equal(t, []recipe.Role{verifyLogin}, roles[name], name)
	}
	assert.Len(t, roles, len(dbtContainersOfTheCompile()))

	seed := goldenSeedBuild(t)
	seed.SourceOverlayURI = goldenFixOverlay
	r = legRecipe(t, model.ModeSeedBuild, fix(seed))
	assert.Equal(t, "sales", r.Job.Project)
	assert.Equal(t, map[string][]recipe.Role{"dbt-job": {verifyLogin}, "dependents-check": {ownLogin}}, rolesOf(r))

	r = legRecipe(t, model.ModeValidation, changed(goldenValidation(t)))
	assert.Equal(t, "sales", r.Job.Project, "a node the fix changed")
	assert.Equal(t, []recipe.Role{verifyLogin}, r.Main().Roles, "a node the fix changed")

	csv := changed(goldenValidation(t))
	csv.NodeType, csv.ValidationOp = "python-csv", "build_from_columns"
	csv.CandidateArtifactURI = "s3://continuo-artifacts/candidate-sql/rel-669e6eb5/fx_csv.json"
	assert.Equal(t, []recipe.Role{verifyLogin, csvSourceRole}, legRecipe(t, model.ModeValidation, csv).Main().Roles,
		"a python-csv node the fix changed, reading its CSV source")

	r = legRecipe(t, model.ModeValidation, changed(goldenSeedCheck(t)))
	assert.Equal(t, "sales", r.Job.Project, "the check of a seed the fix changed")
	assert.Equal(t, []recipe.Role{verifyLogin}, r.Main().Roles, "the check of a seed the fix changed")

	fromProd := fix(ofFinance(goldenValidation(t)))
	fromProd.ValidationOp, fromProd.ProdSchema, fromProd.CandidateArtifactURI, fromProd.CandidateTables = "build_from_prod", "analytics", "", nil
	for name, spec := range map[string]deploy.ValidationJobSpec{
		"the check of a seed the fix did not change":             fix(goldenSeedCheck(t)),
		"a node of the releasing project below the fix's change": fix(goldenValidation(t)),
		"a node of another project below the fix's change":       fix(ofFinance(goldenValidation(t))),
		"another project's table copied from production":         fromProd,
	} {
		r := legRecipe(t, model.ModeValidation, spec)
		assert.Equal(t, spec.ProjectName, r.Job.Project, name)
		assert.Equal(t, []recipe.Role{ownLogin}, r.Main().Roles, name)
	}
}

// A schema Job and a dependents drop run continuo's own code with the
// project's own login: a schema Job names the releasing project, a dependents
// drop the seed's.
func TestASchemaJobAndADependentsDropRunWithTheProjectsLogin(t *testing.T) {
	goldenDbtRun(t)
	for name, c := range map[string]struct {
		mode model.Mode
		job  command.WorkerJob
	}{
		"a schema Job": {model.ModeSchemaCreate, command.WorkerJob{JobName: "schema-create-669e6eb5", Project: "sales",
			ReleaseID: goldenLegRelease, CandidateSchema: "_candidate_e2e_rel_669e6eb5"}},
		"a dependents drop": {model.ModeDependentsDrop, command.WorkerJob{JobName: "drop-dependents-analytics-fx-rates-1a2b3c4d",
			Project: "sales", Schema: "analytics", Table: "fx_rates", Objects: []string{"analytics.fx_rates_eur"}}},
	} {
		r, err := goldenBuilder().WorkerJobRecipe(c.mode, c.job)
		require.NoError(t, err, name)
		require.NoError(t, r.Check(), name)
		assert.Equal(t, "sales", r.Job.Project, name)
		assert.Equal(t, []recipe.Role{ownLogin}, r.Main().Roles, name)
	}
}

// dbtContainersOfTheCompile are the compile's containers of the team image
// that run dbt: the compile and the four of the parse export.
func dbtContainersOfTheCompile() []string {
	out := []string{compileleg.CompileContainer}
	for _, ctx := range []compileleg.ParseContext{compileleg.Prod, compileleg.Candidate} {
		out = append(out, compileleg.ParseContainer(ctx), compileleg.RehearsalContainer(ctx))
	}
	return out
}
