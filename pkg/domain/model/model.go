package model

import (
	"fmt"
)

type ExecutionStatus string

const (
	Queue      ExecutionStatus = "queue"
	Running    ExecutionStatus = "running"
	Successful ExecutionStatus = "successful"
	Failed     ExecutionStatus = "failed"
)

// NodeType, its values, NodeTypes(), IsValid() and Runtime() are generated from
// the node_type vocabulary in pkg/streams/contract.yaml (vocabulary.gen.go).

// IsPython reports whether this node type runs on the python runtime image
// rather than the dbt toolchain. Family-branching call sites use it, never a
// direct equality against one python kind.
func (t NodeType) IsPython() bool {
	return t.Runtime() == NodeRuntimePython
}

// IsExternal reports whether this node type only marks a table another system
// loads: no continuo toolchain builds it, so it is never run, built, validated
// or fixed.
func (t NodeType) IsExternal() bool {
	return t.Runtime() == NodeRuntimeExternal
}

// IsBuilt reports whether a release builds a node of this type: it runs on the
// dbt or the python runtime and is not a dbt test, which only validates.
func (t NodeType) IsBuilt() bool {
	r := t.Runtime()
	return (r == NodeRuntimeDbt || r == NodeRuntimePython) && t != NodeTypeDbtTest
}

// BuiltNodeTypes returns every node type for which IsBuilt holds, in
// declaration order. A query that must leave out a table no node builds lists
// these canonical names rather than excluding one it knows.
func BuiltNodeTypes() []NodeType {
	var built []NodeType
	for _, t := range NodeTypes() {
		if t.IsBuilt() {
			built = append(built, t)
		}
	}
	return built
}

// ReplacesTable reports whether every run of a Python node with this mode builds
// a new table and puts it in the place of the old one. An empty mode, of a node a
// release does not state it for, keeps the table.
func (v ModeType) ReplacesTable() bool { return v == ModeTypeReplace }

// IsDormant reports whether a node of type t with this schedule is dormant: a
// release builds it and it belongs to no schedule. A run started by hand
// executes it, and any run whose task creates the table of a seed or of a Python
// node again includes it only to rebuild it, as a view or materialized view below
// that node. A
// rerun or rebase of such a run executes that rebuild again when the rebuild
// did not finish. A dbt test, a table no node builds and an undeclared type are
// never dormant.
// Go components ask this function rather than restate the rule;
// topology-controller's is_dormant is its Python twin, and
// testdata/dormant_cases.json pins the two to each other.
func IsDormant(t NodeType, schedule string) bool {
	return schedule == "" && t.IsBuilt()
}

// ParseNodeType converts a raw string to NodeType. It returns an error naming
// the value and every valid node type for an empty or undeclared value.
func ParseNodeType(s string) (NodeType, error) {
	t := NodeType(s)
	if !t.IsValid() {
		return "", fmt.Errorf("unknown node_type %q (valid: %v)", s, NodeTypes())
	}
	return t, nil
}

// Command returns the container command slice for this NodeType.
// This is the single source of truth for the dbt CLI mapping. A production
// seed load is a normal, non-destructive `dbt seed`: it inserts new/changed
// rows without dropping the table. It is NOT a full refresh — rebuilding a
// seed from scratch (`dbt seed --full-refresh`) is a separate, explicit
// operation, never issued by an automatic or scheduled load.
func (t NodeType) Command(tableName string) []string {
	switch t {
	case NodeTypeDbtSeed:
		return []string{"dbt", "seed", "--select", tableName}
	case NodeTypeDbtSnapshot:
		return []string{"dbt", "snapshot", "--select", tableName}
	default: // NodeTypeDbtModel
		return []string{"dbt", "run", "--select", tableName}
	}
}
