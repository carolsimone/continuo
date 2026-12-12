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
	warehouseRole = recipe.Role{Name: pkgmodel.SecretRoleWarehouse}
	verifyRole    = recipe.Role{Name: pkgmodel.SecretRoleWarehouseVerify}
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
		assert.Equal(t, []recipe.Role{warehouseRole}, roles["dbt-job"], c.name)
		if _, ok := roles["dependents-check"]; ok {
			assert.Equal(t, []recipe.Role{warehouseRole}, roles["dependents-check"], c.name)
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
	assert.Equal(t, []recipe.Role{warehouseRole}, plan.Recipe.Main().Roles, "python-node")

	api := goldenPythonRun(t)
	api.NodeType, api.SecretRef = "python-api", "continuo-api-crm"
	plan, err = goldenBuilder().TaskRecipe(api)
	require.NoError(t, err)
	assert.Equal(t, []recipe.Role{{Name: pkgmodel.SecretRoleAPISecret, Secret: "continuo-api-crm"}, warehouseRole},
		plan.Recipe.Main().Roles, "python-api")

	csv := goldenPythonRun(t)
	csv.NodeType = "python-csv"
	plan, err = goldenBuilder().TaskRecipe(csv)
	require.NoError(t, err)
	assert.Equal(t, []recipe.Role{warehouseRole, csvSourceRole}, plan.Recipe.Main().Roles, "python-csv")
	for _, e := range plan.Recipe.Main().Env {
		assert.NotContains(t, []string{"S3_ENDPOINT_URL", "AWS_DEFAULT_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"}, e.Name,
			"python-csv: the store's address and keys come with the csv_source role")
	}
}

// Every Job of a release check names the releasing project, whichever
// project its node belongs to: an upstream of another project, built from
// production, reads that project's table with the releasing project's login,
// so the company's grants follow the real dependencies.
func TestEveryJobOfAReleaseCheckNamesTheReleasingProject(t *testing.T) {
	fromProd := goldenValidation(t)
	fromProd.JobName, fromProd.NodeID, fromProd.ProjectName, fromProd.TableName = "validate-crm-churn-669e6eb5", "crm.analytics.churn", "crm", "churn"
	fromProd.ValidationOp, fromProd.ProdSchema, fromProd.CandidateArtifactURI, fromProd.CandidateTables = "build_from_prod", "analytics", "", nil
	for name, c := range map[string]struct {
		mode model.Mode
		spec deploy.ValidationJobSpec
	}{
		"a validation":               {model.ModeValidation, goldenValidation(t)},
		"another project's upstream": {model.ModeValidation, fromProd},
		"a seed build":               {model.ModeSeedBuild, goldenSeedBuild(t)},
		"a compile":                  {model.ModeCompile, goldenCompile(t)},
	} {
		assert.Equal(t, "sales", legRecipe(t, c.mode, c.spec).Job.Project, name)
	}
	assert.Equal(t, []recipe.Role{warehouseRole}, legRecipe(t, model.ModeValidation, fromProd).Main().Roles)
}

// A candidate release's legs run with the releasing project's own login: the
// compile's dbt containers, the seed build's dbt container and its
// dependents check, and each validation.
func TestACandidateReleasesLegsRunWithTheProjectsLogin(t *testing.T) {
	compile := rolesOf(legRecipe(t, model.ModeCompile, goldenCompile(t)))
	for _, name := range dbtContainersOfTheCompile() {
		assert.Equal(t, []recipe.Role{warehouseRole}, compile[name], name)
	}
	assert.Len(t, compile, len(dbtContainersOfTheCompile()), "only the compile's dbt containers reach the warehouse")

	seed := rolesOf(legRecipe(t, model.ModeSeedBuild, goldenSeedBuild(t)))
	assert.Equal(t, map[string][]recipe.Role{"dbt-job": {warehouseRole}, "dependents-check": {warehouseRole}}, seed)

	assert.Equal(t, []recipe.Role{warehouseRole}, legRecipe(t, model.ModeValidation, goldenValidation(t)).Main().Roles)
}

// In a fix's release check, the containers that run the fix's code, which no
// person has reviewed, run with the project's verify login, which reaches
// only the candidate schemas: the compile's dbt containers, the seed build's
// dbt container, and the validation of a node built from the fix's code. The
// containers that run only continuo's code and must read production keep the
// project's own login: the seed's dependents check and the copy of an
// upstream built from production.
func TestAFixsCodeRunsWithTheVerifyLogin(t *testing.T) {
	fix := func(s deploy.ValidationJobSpec) deploy.ValidationJobSpec {
		s.Fix = true
		return s
	}
	compile := goldenCompile(t)
	compile.SourceOverlayURI = goldenFixOverlay
	roles := rolesOf(legRecipe(t, model.ModeCompile, fix(compile)))
	for _, name := range dbtContainersOfTheCompile() {
		assert.Equal(t, []recipe.Role{verifyRole}, roles[name], name)
	}
	assert.Len(t, roles, len(dbtContainersOfTheCompile()))

	seed := goldenSeedBuild(t)
	seed.SourceOverlayURI = goldenFixOverlay
	assert.Equal(t, map[string][]recipe.Role{"dbt-job": {verifyRole}, "dependents-check": {warehouseRole}},
		rolesOf(legRecipe(t, model.ModeSeedBuild, fix(seed))))

	assert.Equal(t, []recipe.Role{verifyRole}, legRecipe(t, model.ModeValidation, fix(goldenValidation(t))).Main().Roles,
		"a node built from the fix's compiled SQL")

	csv := fix(goldenValidation(t))
	csv.NodeType, csv.ValidationOp = "python-csv", "build_from_columns"
	csv.CandidateArtifactURI = "s3://continuo-artifacts/candidate-sql/rel-669e6eb5/fx_csv.json"
	assert.Equal(t, []recipe.Role{verifyRole, csvSourceRole}, legRecipe(t, model.ModeValidation, csv).Main().Roles,
		"a python-csv node built from the fix's spec, reading its CSV source")

	fromProd := fix(goldenValidation(t))
	fromProd.ValidationOp, fromProd.ProdSchema, fromProd.CandidateArtifactURI, fromProd.CandidateTables = "build_from_prod", "analytics", "", nil
	assert.Equal(t, []recipe.Role{warehouseRole}, legRecipe(t, model.ModeValidation, fromProd).Main().Roles,
		"an upstream copied from production runs continuo's own SQL and reads production")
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
		assert.Equal(t, []recipe.Role{warehouseRole}, r.Main().Roles, name)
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
