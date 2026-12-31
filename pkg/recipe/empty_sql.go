package recipe

import "slices"

// The empty SQL step is the init container of a release check's build of a
// dbt model or snapshot that turns the node's compiled SQL into a select that
// returns no row, for the project's own dbt to run. It carries no secret role
// and writes a folder a container with the login reads, which the worker takes
// from no other container without a role: it knows this one by its image, one
// of continuo's own, its command, its settings and its folders.
const (
	// EmptySQLContainer is the step's name.
	EmptySQLContainer = "empty-sql"
	// ValidationOpEnv names the setting that tells the validation runtime what
	// to do, and EmptySQLOp its value in the step.
	ValidationOpEnv = "VALIDATION_OP"
	EmptySQLOp      = "write_empty_sql"
)

// ValidationCommand is the command of every container that runs the validation
// runtime, continuo's own continuo-python-runtime-<engine> image: the image's
// default command runs a Python node instead, so a recipe always sets it. What
// it does is told by VALIDATION_OP: an op of the validation_op vocabulary (a
// node's check: build_from_sql, build_from_columns, check_binds, check_seed or
// build_from_prod), a step of an empty run (write_empty_sql, copy_if_exists,
// read_columns), or an op on the candidate schema or on production's tables
// (ensure_schema, drop_schema, tables_exist, drop_dependents).
func ValidationCommand() []string { return []string{"continuo-runtime", "validation-op"} }

// emptySQLEnv are the settings the empty SQL step may have.
var emptySQLEnv = []string{ValidationOpEnv, "NODE_ID", "TABLE_NAME", "DBT_TARGET_SCHEMA", "CANDIDATE_SQL_PATH", "CANDIDATE_TABLES", "EMPTY_SQL_PATH"}

// RunsEmptySQL reports whether c runs the empty SQL step and nothing else: the
// validation runtime's command with EmptySQLOp, no secret role, and no setting
// the step does not know, which could change what the image runs. Which image c
// names, and who writes the folders it reads, is the caller's to judge.
func (c Container) RunsEmptySQL() bool {
	if len(c.Roles) > 0 || !slices.Equal(c.Command, ValidationCommand()) {
		return false
	}
	named := false
	for _, e := range c.Env {
		if !slices.Contains(emptySQLEnv, e.Name) || (e.Name == ValidationOpEnv && e.Value != EmptySQLOp) {
			return false
		}
		named = named || e.Name == ValidationOpEnv
	}
	return named
}
