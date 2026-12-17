package checks_test

import (
	"strings"
	"testing"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/validationresult"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mapping(secret string) secretroles.Mapping { return secretroles.Mapping{Secret: secret} }

// roles maps two projects to logins of their own and a third to sales's
// warehouse login, as a company that shares one login does.
var roles = secretroles.Map{
	"sales": {Roles: map[model.SecretRole]secretroles.Mapping{
		model.SecretRoleWarehouse: mapping("warehouse-sales"), model.SecretRoleWarehouseVerify: mapping("warehouse-sales-verify"),
		model.SecretRoleCSVSource: mapping("csv")}},
	"crm":    {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: mapping("warehouse-crm")}},
	"crm-py": {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: mapping("warehouse-sales")}},
}

var images = checks.Images{Worker: "ghcr.io/carolsimone/continuo-worker@sha256:1", ContinuoDbt: "ghcr.io/carolsimone/continuo-dbt@sha256:2",
	Validation: "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:3"}

func TestEachLoginIsCheckedOnceAndNamedByEveryProjectAndRoleThatMapsIt(t *testing.T) {
	logins := checks.Logins(roles)
	var names []string
	for _, l := range logins {
		names = append(names, l.String())
	}
	assert.Equal(t, []string{
		"the login of crm (warehouse)",
		"the login of crm-py (warehouse), sales (warehouse)",
		"the login of sales (warehouse_verify)",
	}, names, "csv_source is no warehouse login")
}

func TestAMappingWithOtherKeysIsAnotherLogin(t *testing.T) {
	m := secretroles.Map{
		"a": {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: {Secret: "s", Keys: []secretroles.Key{{Env: "U", Key: "a"}}}}},
		"b": {Roles: map[model.SecretRole]secretroles.Mapping{model.SecretRoleWarehouse: {Secret: "s", Keys: []secretroles.Key{{Env: "U", Key: "b"}}}}},
	}
	assert.Len(t, checks.Logins(m), 2)
}

// The worker's candidate schema names its tenant and its id, with a hash of
// both, so the workers of two tenants that share a warehouse never share one,
// whatever their ids; it fits Postgres' 63 bytes and the check-sql rule.
func TestTheWorkersCandidateSchemaIsItsTenantsAndFitsPostgres(t *testing.T) {
	acme := checks.Warehouse{Tenant: "acme", WorkerID: "eu-1"}.Schema()
	assert.Regexp(t, `^_candidate_worker_acme_eu_1_[0-9a-f]{8}$`, acme)
	assert.Equal(t, acme, checks.Warehouse{Tenant: "acme", WorkerID: "eu-1"}.Schema(), "a worker keeps its schema")
	assert.NotEqual(t, acme, checks.Warehouse{Tenant: "globex", WorkerID: "eu-1"}.Schema(), "two tenants' workers of one id")
	assert.NotEqual(t, checks.Warehouse{Tenant: "a-b", WorkerID: "c"}.Schema(), checks.Warehouse{Tenant: "a", WorkerID: "b-c"}.Schema(),
		"a dash that moves between the tenant and the id")
	long := checks.Warehouse{Tenant: strings.Repeat("t", 63), WorkerID: strings.Repeat("a", 60) + "-1"}
	other := long
	other.WorkerID = strings.Repeat("a", 60) + "-2"
	assert.LessOrEqual(t, len(long.Schema()), 63)
	assert.Regexp(t, `^_candidate_[A-Za-z0-9_]+$`, long.Schema())
	assert.NotEqual(t, long.Schema(), other.Schema())
}

func TestOnDuckDBOrWithOneLoginOnlyTheReachIsChecked(t *testing.T) {
	duck := checks.PlanWarehouse(checks.Warehouse{Engine: "duckdb", WorkerID: "w", Images: images}, checks.Logins(roles))
	assert.False(t, duck.Shared)
	assert.Equal(t, 3, duck.Logins())
	r := duck.LoginJob(0, false)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "reach"}, names(r))

	one := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "w", Images: images},
		checks.Logins(secretroles.Map{"sales": roles["sales"]})[:1])
	assert.False(t, one.Shared)
}

func names(r recipe.Recipe) []string {
	var out []string
	for _, c := range r.Containers {
		out = append(out, c.Name)
	}
	return out
}

func TestWithTwoLoginsTheFirstWarehouseLoginBuildsAndEveryOtherReadsIt(t *testing.T) {
	w := checks.Warehouse{Engine: "postgres", Tenant: "acme", WorkerID: "w-1", Images: images}
	p := checks.PlanWarehouse(w, checks.Logins(roles))
	require.True(t, p.Shared)
	assert.Equal(t, 2, p.Logins(), "the creator is no other login")

	create := p.CreateJob()
	assert.Equal(t, "crm", create.Job.Project, "the first project's warehouse login builds the table")
	assert.Equal(t, []string{recipe.MaskSetupContainer, "check-sql", "reach", "drop-earlier", "create"}, names(create))
	for _, c := range create.Containers[2:] {
		assert.Equal(t, []recipe.Role{{Name: model.SecretRoleWarehouse}}, c.Roles, c.Name)
		assert.Equal(t, []string{"/continuo-bin/mask", "--", "continuo-runtime", "validation-op"}, c.Command, "%s runs under mask", c.Name)
		assert.Equal(t, images.Validation, c.Image)
	}
	assert.Equal(t, []string{"worker", "check-sql", "/check", w.Schema()}, create.Containers[1].Command)
	assert.Equal(t, images.Worker, create.Containers[1].Image)
	assert.Empty(t, create.Containers[1].Roles, "the worker's own step carries no role")
	build := create.Main()
	assert.Contains(t, build.Env, recipe.EnvVar{Name: "VALIDATION_OP", Value: "build_from_sql"})
	assert.Contains(t, build.Env, recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: w.Schema()})
	assert.Contains(t, build.Env, recipe.EnvVar{Name: "CANDIDATE_SQL_PATH", Value: "/check/create.sql"})
	assert.ElementsMatch(t, []string{"continuo-bin", "tmp-mask-setup", "check", "tmp-reach", "tmp-drop-earlier", "tmp-create"}, create.Scratch)

	verify := p.LoginJob(1, true)
	assert.Equal(t, "sales", verify.Job.Project)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "check-sql", "reach", "read"}, names(verify))
	assert.Equal(t, []recipe.Role{{Name: model.SecretRoleWarehouseVerify}}, verify.Main().Roles)
	assert.Contains(t, verify.Main().Env, recipe.EnvVar{Name: "CANDIDATE_SQL_PATH", Value: "/check/read.sql"})
	assert.Contains(t, verify.Main().Env, recipe.EnvVar{Name: "TABLE_NAME", Value: "worker_check_2"})

	reachOnly := p.LoginJob(1, false)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "reach"}, names(reachOnly), "with no table to read, only the reach")

	drop := p.DropJob()
	assert.Equal(t, "crm", drop.Job.Project)
	assert.Contains(t, drop.Main().Env, recipe.EnvVar{Name: "VALIDATION_OP", Value: "drop_schema"})
}

func TestTheCheckSQLReadsTheFirstLoginsTable(t *testing.T) {
	create, read := checks.CheckSQL("_candidate_worker_w")
	assert.Equal(t, "SELECT 1 AS worker_check", create)
	assert.Equal(t, "SELECT * FROM _candidate_worker_w.worker_check", read)
}

func ended(name string, exit int32, message string) checks.ContainerOutcome {
	return checks.ContainerOutcome{Name: name, Ended: true, ExitCode: exit, Message: message}
}

func ok(steps ...string) checks.JobOutcome {
	o := checks.JobOutcome{}
	for _, s := range steps {
		o.Containers = append(o.Containers, ended(s, 0, ""))
	}
	return o
}

var resultBlock = validationresult.SentinelBegin + "\n" +
	`{"schema_version": 1, "status": "error", "message": "cannot connect to the warehouse (engine 'postgres'): password authentication failed for user \"continuo_wh_crm\"", "failures": 0, "unique_id": "worker-check.reach", "reason": "warehouse_unreachable"}` +
	"\n" + validationresult.SentinelEnd

func TestALoginThatCannotReachTheWarehouseIsNamedWithTheWarehousesWords(t *testing.T) {
	p := checks.PlanWarehouse(checks.Warehouse{Engine: "postgres", WorkerID: "w", Images: images}, checks.Logins(roles))
	create := ok(recipe.MaskSetupContainer, "check-sql")
	create.Containers = append(create.Containers, ended("reach", 1, "INFO starting\n"+resultBlock))
	problem := p.WarehouseProblem(create, []checks.JobOutcome{
		ok(recipe.MaskSetupContainer, "reach"), ok(recipe.MaskSetupContainer, "reach")}, ok(recipe.MaskSetupContainer, "drop"))
	assert.Equal(t, `the login of crm (warehouse) cannot reach the warehouse: cannot connect to the warehouse (engine 'postgres'): password authentication failed for user "continuo_wh_crm"; `+
		"whether the logins share the candidate schemas is not checked until the login of crm (warehouse) builds the first table", problem)
	assert.False(t, p.Created(create))
}

func TestAMissingShareNamesTheLoginTheGrantAndTheGuide(t *testing.T) {
	w := checks.Warehouse{Engine: "postgres", Tenant: "acme", WorkerID: "w", Images: images}
	p := checks.PlanWarehouse(w, checks.Logins(roles))
	create := ok(recipe.MaskSetupContainer, "check-sql", "reach", "drop-earlier", "create")
	require.True(t, p.Created(create))
	denied := ok(recipe.MaskSetupContainer, "check-sql", "reach")
	denied.Containers = append(denied.Containers, ended("read", 2, "ERROR op=build_from_sql on schema "+w.Schema()+": permission denied for table worker_check"))
	problem := p.WarehouseProblem(create, []checks.JobOutcome{ok(recipe.MaskSetupContainer, "check-sql", "reach", "read"), denied},
		ok(recipe.MaskSetupContainer, "drop"))
	assert.Equal(t, "the login of sales (warehouse_verify) cannot build a table in candidate schema "+w.Schema()+
		" that reads the table the login of crm (warehouse) built there, so the logins do not share the candidate schemas"+
		" (the grant of deploy/WAREHOUSE-LOGINS.md): ERROR op=build_from_sql on schema "+w.Schema()+": permission denied for table worker_check", problem)
}

func TestAContainerThatCannotStartAndAJobThatDidNotEndAreNamed(t *testing.T) {
	p := checks.PlanWarehouse(checks.Warehouse{Engine: "duckdb", WorkerID: "w", Images: images}, checks.Logins(roles))
	missing := checks.JobOutcome{Containers: []checks.ContainerOutcome{ended(recipe.MaskSetupContainer, 0, ""),
		{Name: "reach", Image: images.Validation, Waiting: `CreateContainerConfigError: secret "warehouse-crm" not found`}}}
	late := checks.JobOutcome{Problem: "did not start a container within 2m0s"}
	problem := p.WarehouseProblem(checks.JobOutcome{}, []checks.JobOutcome{missing, late, ok(recipe.MaskSetupContainer, "reach")}, checks.JobOutcome{})
	assert.Equal(t, `the login of crm (warehouse): its container reach could not start (`+images.Validation+`): CreateContainerConfigError: secret "warehouse-crm" not found; `+
		"the login of crm-py (warehouse), sales (warehouse): its check Job did not start a container within 2m0s", problem)
}

func TestEveryLoginThatReachedAndSharedPassesTheCheck(t *testing.T) {
	p := checks.PlanWarehouse(checks.Warehouse{Engine: "trino", WorkerID: "w", Images: images}, checks.Logins(roles))
	read := ok(recipe.MaskSetupContainer, "check-sql", "reach", "read")
	assert.Empty(t, p.WarehouseProblem(ok(recipe.MaskSetupContainer, "check-sql", "reach", "drop-earlier", "create"),
		[]checks.JobOutcome{read, read}, ok(recipe.MaskSetupContainer, "drop")))
}

func TestAFailedDropIsNamed(t *testing.T) {
	w := checks.Warehouse{Engine: "postgres", Tenant: "acme", WorkerID: "w", Images: images}
	p := checks.PlanWarehouse(w, checks.Logins(roles))
	read := ok(recipe.MaskSetupContainer, "check-sql", "reach", "read")
	drop := ok(recipe.MaskSetupContainer)
	drop.Containers = append(drop.Containers, ended("drop", 2, "must be owner of schema "+w.Schema()))
	assert.Equal(t, "the login of crm (warehouse) cannot drop the worker's candidate schema "+w.Schema()+": must be owner of schema "+w.Schema(),
		p.WarehouseProblem(ok(recipe.MaskSetupContainer, "check-sql", "reach", "drop-earlier", "create"), []checks.JobOutcome{read, read}, drop))
}

func TestTheEnginesAreTheChartsAndOnlyDuckDBHasNoLogins(t *testing.T) {
	assert.Equal(t, []string{"postgres", "trino", "duckdb"}, checks.Engines())
	assert.True(t, checks.SharesByLogins("postgres"))
	assert.True(t, checks.SharesByLogins("trino"))
	assert.False(t, checks.SharesByLogins("duckdb"))
}
