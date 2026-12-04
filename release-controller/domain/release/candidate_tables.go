package release

import (
	"slices"
	"strings"
)

// CandidateTables is the table list the validation pod of node id is given: the
// tables of the node's upstreams that the release check builds in the candidate
// schema, each as a [schema, relation] pair split from the upstream's
// ResolvedRelationID (the relation its build writes, lower case), sorted and
// listed once.
//
// The pod points each listed table at the candidate schema in the node's
// compiled SQL, so the node is checked against the candidate tables and never
// reads production. Left out:
//   - an unknown-external table: nothing builds it, so the read stays on the
//     table outside continuo;
//   - the node's own table: the pod drops and builds it in the candidate schema,
//     so the node's read of itself (an incremental model's {{ this }}) stays on
//     production;
//   - an upstream the topology does not hold.
//
// A node the topology does not hold gets an empty list.
func CandidateTables(topo Topology, id string) [][2]string {
	byID := make(map[string]Node, len(topo))
	for _, n := range topo {
		byID[n.UniqueID] = n
	}
	tables := [][2]string{}
	node, ok := byID[id]
	if !ok {
		return tables
	}
	own := node.writtenRelation()
	seen := map[[2]string]bool{}
	for _, upID := range node.UpstreamUniqueIDs {
		up, ok := byID[upID]
		if !ok || up.IsExternal() {
			continue
		}
		table := up.writtenRelation()
		if table == own || seen[table] {
			continue
		}
		seen[table] = true
		tables = append(tables, table)
	}
	slices.SortFunc(tables, func(a, b [2]string) int {
		return strings.Compare(a[0]+"\x00"+a[1], b[0]+"\x00"+b[1])
	})
	return tables
}

// writtenRelation is the [schema, relation] of the table the node's build
// writes, in lower case: ResolvedRelationID split at its first dot (a schema
// holds no dot), else the declared schema and relation.
func (n Node) writtenRelation() [2]string {
	if schema, relation, ok := strings.Cut(n.ResolvedRelationID, "."); ok {
		return [2]string{schema, relation}
	}
	relation := n.RelationName
	if relation == "" {
		relation = n.TableName
	}
	return [2]string{strings.ToLower(n.SchemaName), strings.ToLower(relation)}
}
