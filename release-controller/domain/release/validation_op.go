package release

import pkg_model "github.com/carolsimone/continuo/pkg/domain/model"

// ValidationOpFor returns how validation prepares node n, and the production
// schema it builds n from (empty unless the op is build_from_prod). A node in
// rebuiltFromCandidate is built from its own candidate code: a python node
// from its validation spec of declared reads and output columns
// (build_from_columns), a dbt test by EXPLAINing its compiled SQL against the
// candidate schema (check_binds), which builds nothing, a seed, whose table
// the seed-build leg already created with no rows, by its seed check
// (check_seed), which confirms the table holds no row and checks the seed's
// values, and any other node from its compiled SQL (build_from_sql). Every
// other node of the validation set is an unchanged upstream with no candidate
// artifact, so it is built empty from its production table whatever its type
// (build_from_prod).
func ValidationOpFor(n Node, rebuiltFromCandidate map[string]bool) (op pkg_model.ValidationOp, prodSchema string) {
	if rebuiltFromCandidate[n.UniqueID] {
		switch {
		case pkg_model.NodeType(n.NodeType).IsPython():
			return pkg_model.ValidationOpBuildFromColumns, ""
		case n.NodeType == string(pkg_model.NodeTypeDbtTest):
			// A test is a leaf, so it is never here as an unchanged upstream.
			return pkg_model.ValidationOpCheckBinds, ""
		case n.NodeType == string(pkg_model.NodeTypeDbtSeed):
			return pkg_model.ValidationOpCheckSeed, ""
		}
		return pkg_model.ValidationOpBuildFromSQL, ""
	}
	return pkg_model.ValidationOpBuildFromProd, n.SchemaName
}
