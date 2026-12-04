package release

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
)

type Topology []Node

type Node struct {
	UniqueID   string
	SchemaName string
	TableName  string
	// RelationName is the relation the node writes, as declared, when it
	// differs from TableName; empty otherwise.
	RelationName string
	// ResolvedRelationID is "<schema>.<resolved name>", lowercased: the
	// physical relation this node's build actually writes. UniqueID is keyed
	// on the DECLARED name; this is keyed on the RESOLVED one — a dbt node's
	// alias when it overrides one, else the same declared name. Two nodes
	// with different declared names but the same alias write the same
	// warehouse table, a collision UniqueID alone cannot see. Empty on a
	// payload from before this field existed; DuplicateClaims falls back to
	// UniqueID in that case.
	ResolvedRelationID string
	ProjectName        string
	NodeType           string
	ContentHash        string
	TestCount          int
	ImageTag           string
	// ImageDigest is the digest (sha256:<64 hex>) of the image ImageTag names,
	// when the node's release named one; empty otherwise.
	ImageDigest       string
	UpstreamUniqueIDs []string
	Schedule          string
	OriginalFilePath  string
	// SecretRef is the continuo-api-* Secret a python-api node's pod receives
	// as env vars; empty for every other node.
	SecretRef string
	// TimeoutSeconds is the node's declared task timeout; 0 when it declares
	// none.
	TimeoutSeconds int
	// SeedColumnsHash is a seed's column fingerprint; empty without compile
	// extras.
	SeedColumnsHash string
	// Materialized is the dbt materialization of a dbt node; empty when it
	// declares none.
	Materialized string
	// FullRefresh is a dbt node's declared `full_refresh` config; nil when it
	// declares none.
	FullRefresh *bool
	// SeedColumns are a seed's declared columns in declaration order.
	SeedColumns []SeedColumn
}

// SeedColumn is one declared column of a seed; Type is empty when the seed
// declares the column without a type.
type SeedColumn struct {
	Name, Type string
}

// IsExternal reports whether the node only marks a table that something
// outside continuo builds. An unknown-external node has no content and nothing builds
// it, so it is never changed, built (from its code or from production) or
// duplicated, and it needs no project.
func (n Node) IsExternal() bool {
	return pkg_model.NodeType(n.NodeType).IsExternal()
}

// WithoutTests returns a copy of the topology without dbt-test nodes. A test
// is validation-only: it is bind-checked in the candidate schema and kept in
// the live release's topology so an unchanged test is not re-checked next release, but it is
// never published to catalog, which draws relations.
func (t Topology) WithoutTests() Topology {
	out := make(Topology, 0, len(t))
	for _, n := range t {
		if n.NodeType == string(pkg_model.NodeTypeDbtTest) {
			continue
		}
		out = append(out, n)
	}
	return out
}
