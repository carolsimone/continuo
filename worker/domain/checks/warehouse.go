package checks

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
)

// The warehouse check signs in to the warehouse with every login the worker
// maps for a project's warehouse and warehouse_verify roles. A release check
// builds each table with the login of the project that owns it, in one
// candidate schema every login shares (deploy/WAREHOUSE-LOGINS.md), so on an
// engine with logins and two or more of them the check also proves that
// share: the first project's warehouse login builds an empty table in the
// worker's own candidate schema, every other login builds one there that
// reads it, and the first login drops the schema at the end.

// Engines are the warehouse engines the worker knows (WAREHOUSE_ENGINE): the
// chart's validation.engine values.
func Engines() []string { return []string{"postgres", "trino", "duckdb"} }

// SharesByLogins reports whether engine keeps each login to the grants it was
// given, so the candidate schemas are shared by a grant: every engine but
// DuckDB, whose lake has no logins of its own.
func SharesByLogins(engine string) bool { return engine != "duckdb" }

// Use is one project's role that maps a login.
type Use struct {
	Project string
	Role    model.SecretRole
}

// Login is one warehouse login the worker maps: one Secret mapping
// (secretroles.Mapping), which every Use in Uses maps.
type Login struct {
	Uses []Use
}

// String names the login by every project and role that maps it:
// "the login of sales (warehouse)", or "the login of sales (warehouse), crm
// (warehouse)" for one that two map.
func (l Login) String() string {
	parts := make([]string, 0, len(l.Uses))
	for _, u := range l.Uses {
		parts = append(parts, u.Project+" ("+string(u.Role)+")")
	}
	return "the login of " + strings.Join(parts, ", ")
}

// first is the Use a check Job of the login runs for: its project's roles
// mount the login's Secret.
func (l Login) first() Use { return l.Uses[0] }

// warehouseRoles are the roles whose logins the warehouse check signs in
// with, in the order a project's roles are listed.
var warehouseRoles = []model.SecretRole{model.SecretRoleWarehouse, model.SecretRoleWarehouseVerify}

// Logins are the warehouse logins m maps, each once however many projects
// and roles map it, named by every one of them: projects in name order, and
// a project's warehouse role before its warehouse_verify role.
func Logins(m secretroles.Map) []Login {
	projects := make([]string, 0, len(m))
	for p := range m {
		projects = append(projects, p)
	}
	sort.Strings(projects)
	var out []Login
	index := map[string]int{}
	for _, p := range projects {
		for _, role := range warehouseRoles {
			mapping, ok := m[p].Roles[role]
			if !ok {
				continue
			}
			key := loginKey(mapping)
			if i, seen := index[key]; seen {
				out[i].Uses = append(out[i].Uses, Use{Project: p, Role: role})
				continue
			}
			index[key] = len(out)
			out = append(out, Login{Uses: []Use{{Project: p, Role: role}}})
		}
	}
	return out
}

// loginKey is what makes two mappings one login: the same Secret, keys and
// plain values.
func loginKey(m secretroles.Mapping) string {
	parts := []string{m.Secret}
	for _, k := range m.Keys {
		parts = append(parts, "k"+k.Env+"="+k.Key)
	}
	for _, v := range m.Values {
		parts = append(parts, "v"+v.Env+"="+v.Value)
	}
	return strings.Join(parts, "\x00")
}

// Warehouse is what the warehouse check's Jobs need from the worker's
// settings: the engine, continuo's images, and the worker's tenant and id,
// which name its candidate schema.
type Warehouse struct {
	Engine   string
	Tenant   string
	WorkerID string
	Images   Images
}

// Schema is the worker's own candidate schema, in which the warehouse check
// builds its tables: _candidate_worker_<tenant>_<id>_<hash>, with each '-' as
// '_' and the tenant and id cut to their first 36 bytes together, so the name
// fits the 63 bytes Postgres keeps. The hash, the first 8 hex digits of the
// SHA-256 of the tenant and the id, keeps the schemas of two workers apart
// whatever their tenants and ids, so the workers of two tenants that share a
// warehouse never drop each other's.
func (w Warehouse) Schema() string {
	const prefix, readable = "_candidate_worker_", 36
	name := strings.ReplaceAll(w.Tenant+"_"+w.WorkerID, "-", "_")
	if len(name) > readable {
		name = name[:readable]
	}
	sum := sha256.Sum256([]byte(w.Tenant + "\x00" + w.WorkerID))
	return prefix + name + "_" + hex.EncodeToString(sum[:4])
}

// The table the first login builds in the worker's candidate schema, the
// folder the check-sql step writes the builds' SQL into, and the two files it
// writes there.
const (
	CheckTable    = "worker_check"
	checkSQL      = "check-sql"
	checkSQLPath  = "/check"
	CreateSQLFile = "create.sql"
	ReadSQLFile   = "read.sql"
)

// CheckSQL is the SQL of the warehouse check's builds in schema: create
// shapes the first login's table, read reads that table, which every other
// login builds its own table from.
func CheckSQL(schema string) (create, read string) {
	return "SELECT 1 AS " + CheckTable, "SELECT * FROM " + schema + "." + CheckTable
}

// WarehousePlan is the check Jobs of the warehouse check.
type WarehousePlan struct {
	w Warehouse
	// Shared is true when the check proves that the logins share the
	// candidate schemas: on an engine with logins, with a warehouse login to
	// build the first table and at least one other login.
	Shared bool
	// creator is the login that builds the first table and drops the
	// schema; others are every other login (every login when !Shared).
	creator Login
	others  []Login
}

// PlanWarehouse returns the warehouse check's plan for logins.
func PlanWarehouse(w Warehouse, logins []Login) WarehousePlan {
	p := WarehousePlan{w: w, others: logins}
	if !SharesByLogins(w.Engine) || len(logins) < 2 {
		return p
	}
	for i, l := range logins {
		if slices.ContainsFunc(l.Uses, func(u Use) bool { return u.Role == model.SecretRoleWarehouse }) {
			p.Shared, p.creator = true, l
			p.others = slices.Delete(slices.Clone(logins), i, i+1)
			return p
		}
	}
	return p
}

// Logins is how many logins the plan signs in with beside the creator: one
// check Job each (LoginJob).
func (p WarehousePlan) Logins() int { return len(p.others) }

// The validation runtime's ops the warehouse check runs beside
// build_from_sql (model.ValidationOpBuildFromSQL): its reach and the drop of
// a candidate schema.
const (
	opWarehouseCheck = "warehouse_check"
	opDropSchema     = "drop_schema"
)

// The containers of the warehouse check's Jobs.
const (
	stepReach       = "reach"
	stepDropEarlier = "drop-earlier"
	stepCreate      = "create"
	stepRead        = "read"
	stepDrop        = "drop"
)

// CreateJob is the recipe of the Job in which the creator signs in, drops the
// worker's candidate schema an earlier check may have left, and builds the
// first table there (the schema with it).
func (p WarehousePlan) CreateJob() recipe.Recipe {
	r := p.loginJob("warehouse-create", p.creator)
	r.Containers = append(r.Containers, p.checkSQL(),
		p.op(stepReach, p.creator, true, opWarehouseCheck),
		p.op(stepDropEarlier, p.creator, true, opDropSchema, recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: p.w.Schema()}),
		p.build(stepCreate, p.creator, CheckTable, CreateSQLFile))
	return withScratch(r)
}

// LoginJob is the recipe of the Job of the i-th login beside the creator: it
// signs in and, when read is true (the creator built its table), builds a
// table in the worker's candidate schema that reads the creator's.
func (p WarehousePlan) LoginJob(i int, read bool) recipe.Recipe {
	l := p.others[i]
	r := p.loginJob(fmt.Sprintf("warehouse-%d", i), l)
	if !read {
		r.Containers = append(r.Containers, p.op(stepReach, l, false, opWarehouseCheck))
		return withScratch(r)
	}
	r.Containers = append(r.Containers, p.checkSQL(),
		p.op(stepReach, l, true, opWarehouseCheck),
		p.build(stepRead, l, fmt.Sprintf("%s_%d", CheckTable, i+1), ReadSQLFile))
	return withScratch(r)
}

// DropJob is the recipe of the Job in which the creator drops the worker's
// candidate schema, after every login's Job ended.
func (p WarehousePlan) DropJob() recipe.Recipe {
	r := p.loginJob("warehouse-drop", p.creator)
	r.Containers = append(r.Containers, p.op(stepDrop, p.creator, false, opDropSchema,
		recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: p.w.Schema()}))
	return withScratch(r)
}

// loginJob is a check Job of kind for login l, with its mask-setup step.
func (p WarehousePlan) loginJob(kind string, l Login) recipe.Recipe {
	r := newJob(kind, l.first().Project)
	r.Containers = []recipe.Container{maskSetup(p.w.Images.ContinuoDbt)}
	return r
}

// checkSQL is the worker's own step that writes the builds' SQL into the
// Job's folder: the worker's image, which carries no secret role.
func (p WarehousePlan) checkSQL() recipe.Container {
	return recipe.Container{Name: checkSQL, Init: true, Image: p.w.Images.Worker,
		Command: []string{"worker", checkSQL, checkSQLPath, p.w.Schema()}, Profile: recipe.ProfileNonroot,
		Mounts: []recipe.Mount{{Scratch: "check", Path: checkSQLPath}}}
}

// op is a container named name that runs the validation runtime's op with
// login l's role, under mask, with env beside VALIDATION_OP.
func (p WarehousePlan) op(name string, l Login, init bool, op string, env ...recipe.EnvVar) recipe.Container {
	return recipe.Container{Name: name, Init: init, Image: p.w.Images.Validation,
		Command: masked(recipe.ValidationCommand()...),
		Env:     append([]recipe.EnvVar{{Name: recipe.ValidationOpEnv, Value: op}, {Name: "NODE_ID", Value: "worker-check." + name}}, env...),
		Roles:   []recipe.Role{{Name: l.first().Role}}, Profile: recipe.ProfileNonroot,
		Mounts: []recipe.Mount{{Scratch: continuoBin, Path: continuoBinPath, ReadOnly: true},
			{Scratch: "tmp-" + name, Path: "/tmp"}}}
}

// build is the main container named name that builds table, empty, in the
// worker's candidate schema from the SQL of file, with login l.
func (p WarehousePlan) build(name string, l Login, table, file string) recipe.Container {
	c := p.op(name, l, false, string(model.ValidationOpBuildFromSQL),
		recipe.EnvVar{Name: "DBT_TARGET_SCHEMA", Value: p.w.Schema()},
		recipe.EnvVar{Name: "TABLE_NAME", Value: table},
		recipe.EnvVar{Name: "CANDIDATE_SQL_PATH", Value: checkSQLPath + "/" + file},
		recipe.EnvVar{Name: "CANDIDATE_TABLES", Value: "[]"})
	c.Mounts = append(c.Mounts, recipe.Mount{Scratch: "check", Path: checkSQLPath, ReadOnly: true})
	return c
}

// Created reports whether the creator's Job built the first table.
func (p WarehousePlan) Created(o JobOutcome) bool {
	c, ok := o.Container(stepCreate)
	return o.Problem == "" && ok && c.Ended && c.ExitCode == 0
}

// WarehouseProblem is why the warehouse check failed, given how its Jobs
// ended, or the empty text when every login reached the warehouse and, when
// the plan is Shared, built its table: one sentence per login that failed,
// naming every project and role that maps it, and, when the creator built no
// table, a sentence that the logins' sharing of the candidate schemas is
// not checked. create and drop are the creator's Jobs (zero when the plan is
// not Shared); logins are the outcomes of LoginJob, in its order.
func (p WarehousePlan) WarehouseProblem(create JobOutcome, logins []JobOutcome, drop JobOutcome) string {
	var problems []string
	schema := p.w.Schema()
	if p.Shared {
		if s := p.stepsProblem(p.creator, create, []string{stepReach, stepDropEarlier, stepCreate}, map[string]string{
			stepDropEarlier: "cannot drop the worker's candidate schema " + schema + ", which an earlier check left",
			stepCreate:      "cannot build a table in the worker's candidate schema " + schema,
		}); s != "" {
			problems = append(problems, s)
		}
		if !p.Created(create) {
			problems = append(problems, "whether the logins share the candidate schemas is not checked until "+p.creator.String()+" builds the first table")
		}
	}
	for i, o := range logins {
		if i >= len(p.others) {
			break
		}
		l := p.others[i]
		if s := p.stepsProblem(l, o, []string{stepReach, stepRead}, map[string]string{
			stepRead: "cannot build a table in candidate schema " + schema + " that reads the table " + p.creator.String() +
				" built there, so the logins do not share the candidate schemas (the grant of deploy/WAREHOUSE-LOGINS.md)",
		}); s != "" {
			problems = append(problems, s)
		}
	}
	if p.Shared {
		if s := p.stepsProblem(p.creator, drop, []string{stepDrop}, map[string]string{
			stepDrop: "cannot drop the worker's candidate schema " + schema,
		}); s != "" {
			problems = append(problems, s)
		}
	}
	return bounded(strings.Join(problems, "; "), maxProblemBytes)
}

// stepsProblem is why the Job of login l failed, or the empty text when its
// steps all ran and exited 0: the Job's own problem, a step of the worker's
// own (mask-setup, check-sql) that failed, or the first of steps that did
// not succeed, with what it was for (what; "cannot reach the warehouse" for
// the reach step).
func (p WarehousePlan) stepsProblem(l Login, o JobOutcome, steps []string, what map[string]string) string {
	if o.Problem != "" {
		return l.String() + ": its check Job " + o.Problem
	}
	for _, own := range []string{recipe.MaskSetupContainer, checkSQL} {
		if c, ok := o.Container(own); ok && failure(c) != "" {
			return l.String() + ": its check Job failed before signing in, " + failure(c)
		}
	}
	for _, step := range steps {
		c, ok := o.Container(step)
		if !ok {
			continue
		}
		if c.Waiting != "" || !c.Ended {
			return l.String() + ": " + failure(c)
		}
		if c.ExitCode == 0 {
			continue
		}
		did := what[step]
		if step == stepReach {
			did = "cannot reach the warehouse"
		}
		if msg := messageOf(c.Message); msg != "" {
			return l.String() + " " + did + ": " + bounded(msg, maxDetailBytes)
		}
		return fmt.Sprintf("%s %s (its container %s exited %d)", l.String(), did, step, c.ExitCode)
	}
	return ""
}
