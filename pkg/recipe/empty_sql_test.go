package recipe_test

import (
	"testing"

	"github.com/carolsimone/continuo/pkg/recipe"
)

// emptySQLStep is the empty SQL step of a release check's build of a model.
func emptySQLStep() recipe.Container {
	return recipe.Container{Name: recipe.EmptySQLContainer, Command: []string{"continuo-runtime", "validation-op"},
		Env: []recipe.EnvVar{
			{Name: "VALIDATION_OP", Value: "write_empty_sql"}, {Name: "NODE_ID", Value: "sales.analytics.fct_orders"},
			{Name: "TABLE_NAME", Value: "fct_orders"}, {Name: "DBT_TARGET_SCHEMA", Value: "_candidate_rel_1"},
			{Name: "CANDIDATE_SQL_PATH", Value: "/candidate/compiled.sql"}, {Name: "CANDIDATE_TABLES", Value: "[]"},
			{Name: "EMPTY_SQL_PATH", Value: "/empty-run/node.sql"},
		}}
}

// A container runs the empty SQL step when it runs the validation runtime for
// that op alone, with no secret role and no setting that could change what the
// image runs.
func TestRunsEmptySQL(t *testing.T) {
	if !emptySQLStep().RunsEmptySQL() {
		t.Fatal("the empty SQL step does not count as one")
	}
	for name, change := range map[string]func(*recipe.Container){
		"a role":           func(c *recipe.Container) { c.Roles = []recipe.Role{{Name: "warehouse"}} },
		"another command":  func(c *recipe.Container) { c.Command = []string{"continuo-runtime", "run"} },
		"an argument more": func(c *recipe.Container) { c.Command = append(c.Command, "--help") },
		"no command":       func(c *recipe.Container) { c.Command = nil },
		"another op":       func(c *recipe.Container) { c.Env[0].Value = "build_from_sql" },
		"no op":            func(c *recipe.Container) { c.Env = c.Env[1:] },
		"a second op": func(c *recipe.Container) {
			c.Env = append(c.Env, recipe.EnvVar{Name: "VALIDATION_OP", Value: "drop_schema"})
		},
		"an unknown setting": func(c *recipe.Container) {
			c.Env = append(c.Env, recipe.EnvVar{Name: "PYTHONPATH", Value: "/candidate"})
		},
		"a warehouse setting": func(c *recipe.Container) { c.Env = append(c.Env, recipe.EnvVar{Name: "POSTGRES_HOST", Value: "db"}) },
	} {
		c := emptySQLStep()
		change(&c)
		if c.RunsEmptySQL() {
			t.Errorf("%s: a container that does more than the empty SQL step counts as one", name)
		}
	}
}
