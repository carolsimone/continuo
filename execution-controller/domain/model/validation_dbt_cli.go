// Package model contains ValidationCommand, the container-command builder for
// the mode=validation dispatch path. It deliberately does not extend
// pkg/domain/model.NodeType.Command(): that method's contract is the prod
// path and must stay byte-stable.
package model

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

// ValidationCommand is the container command for every validation and
// candidate-schema-op pod: the merged continuo-python-runtime-<engine>
// image's validation entrypoint. The image's default command runs the
// python-node harness instead, so execution-controller always sets this explicitly.
//
// Every node type — dbt model, snapshot, seed, test, and python model — runs
// the same entrypoint; it dispatches on the VALIDATION_OP env var, one of the
// validation_op vocabulary (build_from_sql | build_from_columns | check_binds |
// check_seed | build_from_prod) or a candidate-schema op (ensure_schema |
// drop_schema):
// build_from_sql reads the node's compiled SQL from the staged file
// CANDIDATE_SQL_PATH, points each upstream CANDIDATE_TABLES lists at the
// candidate schema and runs CREATE TABLE <candidate>.<table> AS (<sql>) WITH NO
// DATA; build_from_columns (python nodes) reads the staged validation spec
// (CANDIDATE_SPEC_PATH) and creates the empty typed table from its declared
// output columns; check_binds (dbt tests) reads the compiled SQL the same way
// and only EXPLAINs it against the candidate schema; check_seed (a seed the
// seed-build leg built with no rows) confirms the seed's candidate table holds
// no row and checks the seed's values, read from the staged seed check file
// (SEED_CHECK_PATH); build_from_prod builds an empty table shaped like the
// production table; ensure_schema and drop_schema create and drop the
// candidate schema itself.
func ValidationCommand(nt pkg_model.NodeType, tableName string) []string {
	return []string{"continuo-runtime", "validation-op"}
}
