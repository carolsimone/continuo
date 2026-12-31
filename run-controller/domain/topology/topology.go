// Package topology models a promoted release's topology as run-controller stores it:
// the release's nodes keyed by schema and table, the edges between them, and
// the pointer to the release that is live for a tenant.
package topology

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// NodeKey identifies a node within a release: "<schema>.<table>", lowercased.
type NodeKey string

// KeyOf returns the key of the node that builds schemaName.tableName.
func KeyOf(schemaName, tableName string) NodeKey {
	return NodeKey(strings.ToLower(schemaName + "." + tableName))
}

// NodeSpec is one node as a release's topology artifact describes it. The
// upstream nodes it reads are named by unique id.
type NodeSpec struct {
	UniqueID        string
	ProjectName     string
	SchemaName      string
	TableName       string
	NodeType        string
	TestCount       *int
	ContentHash     string
	SeedColumnsHash string
	// Materialized is the node's dbt materialization (seed, table, view,
	// materialized_view, ephemeral, incremental); empty when the node has none.
	Materialized string
	// ModeType is how a Python node writes its table; empty on every other node,
	// and on a node of a release that does not state it.
	ModeType model.ModeType
	// FullRefresh is a seed's +full_refresh setting; nil when it leaves it unset
	// and on every other node.
	FullRefresh *bool
	// ResolvedRelationID is the relation the node writes, "<schema>.<name>"
	// with an alias applied; empty when it is the node's own key.
	ResolvedRelationID string
	ImageTag           string
	// ImageDigest is the digest (sha256:<64 hex>) of the image ImageTag names,
	// when the release named one; empty otherwise.
	ImageDigest    string
	SecretRef      string
	ScheduleName   string
	TimeoutSeconds *int
	// Asked is the memory and the CPU the node's contract asks for its Jobs; a
	// field it does not ask for is 0.
	Asked             model.JobAmounts
	UpstreamUniqueIDs []string
}

// Node is one node as stored for a release. TestCount is nil when the number
// of data tests on the node is unknown; TimeoutSeconds is nil when the node
// declares no task timeout.
type Node struct {
	Key             NodeKey
	UniqueID        string
	ProjectName     string
	SchemaName      string
	TableName       string
	NodeType        string
	TestCount       *int
	ContentHash     string
	SeedColumnsHash string
	// Materialized, ModeType, FullRefresh and ResolvedRelationID are the NodeSpec
	// fields of the same names.
	Materialized       string
	ModeType           model.ModeType
	FullRefresh        *bool
	ResolvedRelationID string
	ImageTag           string
	// ImageDigest is the NodeSpec field of the same name: every dispatch of a
	// task of the node carries it, so its Job runs the image by digest.
	ImageDigest    string
	SecretRef      string
	ScheduleName   string
	TimeoutSeconds *int
	// Asked is the NodeSpec field of the same name: every dispatch of a task of
	// the node carries it, so its Job gets what the node asks for.
	Asked model.JobAmounts
}

// Relation returns the relation the node writes: its resolved relation, or its
// key when the release names none.
func (n Node) Relation() string {
	if n.ResolvedRelationID != "" {
		return n.ResolvedRelationID
	}
	return string(n.Key)
}

// ReplacesTable reports whether every run of the node builds a new table and puts
// it in the place of the old one: a Python node whose mode is replace.
func (n Node) ReplacesTable() bool { return n.ModeType == model.ModeTypeReplace }

// IsDormant reports whether the node is dormant, by the rule model.IsDormant
// states and explains, applied to its type and schedule.
func (n Node) IsDormant() bool {
	return model.IsDormant(model.NodeType(n.NodeType), n.ScheduleName)
}

// LoadedNode is what a release states of one node that the success of its task
// needs: the hash of its code; for a seed, the hash of its CSV header and column
// types (empty when the release carried no compile extras for the seed's
// project); and, for a Python node, how it writes its table.
type LoadedNode struct {
	ContentHash     string
	SeedColumnsHash string
	ModeType        model.ModeType
}

// ReplacesTable is Node.ReplacesTable for the node the task loaded.
func (n LoadedNode) ReplacesTable() bool { return n.ModeType == model.ModeTypeReplace }

// Edge records that Downstream reads Upstream. Both nodes belong to the same
// release, and neither is a dbt test.
type Edge struct {
	Upstream   NodeKey
	Downstream NodeKey
}

// Release is one promoted release's topology: its identity, the promotion seq
// it was announced under, the artifact it was read from, its nodes in key
// order and its edges in (upstream, downstream) order.
type Release struct {
	TenantID       string
	ReleaseID      string
	PromotionSeq   int64
	TopologyURI    string
	TopologySHA256 string
	// Bootstrap marks a release promoted without validation.
	Bootstrap bool
	Nodes     []Node
	Edges     []Edge
}

// ErrDuplicateNodeKey reports a release in which two nodes build the same
// relation. Such a release cannot be stored, however often it is delivered.
var ErrDuplicateNodeKey = errors.New("two nodes of one release share a node key")

// NewRelease builds the stored form of a release from its artifact's nodes.
// dbt tests are dropped: they are checked during validation and never run in
// production. An edge is kept when an upstream names another non-test node of
// the release; an upstream that names a test, or a node the release does not
// hold, is dropped, and a repeated upstream yields one edge. The checksum is
// lowercased, the form every reader compares.
func NewRelease(tenantID, releaseID string, seq int64, uri, sha256 string, specs []NodeSpec) (Release, error) {
	nodes := make([]Node, 0, len(specs))
	builtBy := make(map[NodeKey]string, len(specs))
	keyByUniqueID := make(map[string]NodeKey, len(specs))
	for _, s := range specs {
		if isTest(s) {
			continue
		}
		key := KeyOf(s.SchemaName, s.TableName)
		if other, taken := builtBy[key]; taken {
			return Release{}, fmt.Errorf("%w: %q is built by %q and %q", ErrDuplicateNodeKey, key, other, s.UniqueID)
		}
		builtBy[key] = s.UniqueID
		if _, seen := keyByUniqueID[s.UniqueID]; !seen {
			keyByUniqueID[s.UniqueID] = key
		}
		nodes = append(nodes, Node{
			Key:                key,
			UniqueID:           s.UniqueID,
			ProjectName:        s.ProjectName,
			SchemaName:         s.SchemaName,
			TableName:          s.TableName,
			NodeType:           s.NodeType,
			TestCount:          cloneCount(s.TestCount),
			ContentHash:        s.ContentHash,
			SeedColumnsHash:    s.SeedColumnsHash,
			Materialized:       s.Materialized,
			ModeType:           s.ModeType,
			FullRefresh:        cloneFlag(s.FullRefresh),
			ResolvedRelationID: s.ResolvedRelationID,
			ImageTag:           s.ImageTag,
			ImageDigest:        s.ImageDigest,
			SecretRef:          s.SecretRef,
			ScheduleName:       s.ScheduleName,
			TimeoutSeconds:     cloneCount(s.TimeoutSeconds),
			Asked:              s.Asked,
		})
	}

	edges := make([]Edge, 0)
	seen := make(map[Edge]bool)
	for _, s := range specs {
		if isTest(s) {
			continue
		}
		downstream := KeyOf(s.SchemaName, s.TableName)
		for _, id := range s.UpstreamUniqueIDs {
			upstream, ok := keyByUniqueID[id]
			if !ok {
				continue
			}
			e := Edge{Upstream: upstream, Downstream: downstream}
			if seen[e] {
				continue
			}
			seen[e] = true
			edges = append(edges, e)
		}
	}

	slices.SortFunc(nodes, func(a, b Node) int { return cmp.Compare(a.Key, b.Key) })
	slices.SortFunc(edges, func(a, b Edge) int {
		if c := cmp.Compare(a.Upstream, b.Upstream); c != 0 {
			return c
		}
		return cmp.Compare(a.Downstream, b.Downstream)
	})
	return Release{
		TenantID:       tenantID,
		ReleaseID:      releaseID,
		PromotionSeq:   seq,
		TopologyURI:    uri,
		TopologySHA256: strings.ToLower(sha256),
		Nodes:          nodes,
		Edges:          edges,
	}, nil
}

func isTest(s NodeSpec) bool { return s.NodeType == string(model.NodeTypeDbtTest) }

func cloneFlag(b *bool) *bool {
	if b == nil {
		return nil
	}
	v := *b
	return &v
}

func cloneCount(n *int) *int {
	if n == nil {
		return nil
	}
	v := *n
	return &v
}

// Pointer names the release that is live for a tenant and the promotion seq it
// was applied under; TenantID names the tenant when the pointer was read from
// the store. The zero Pointer means no release is live yet.
type Pointer struct {
	TenantID     string
	ReleaseID    string
	PromotionSeq int64
}

// IsZero reports whether p names no release.
func (p Pointer) IsZero() bool { return p.ReleaseID == "" && p.PromotionSeq == 0 }

// PointerOutcome is what one promotion does to the live-release pointer.
type PointerOutcome int

const (
	// PointerMoved: the promotion is newer than the live one (or nothing is
	// live), so its release becomes the live release.
	PointerMoved PointerOutcome = iota + 1
	// PointerRedelivered: the live promotion arrived again; nothing changes.
	PointerRedelivered
	// PointerStale: the promotion is older than the live one; its release is
	// kept as history and the pointer stays.
	PointerStale
	// PointerConflict: another release arrived under the live promotion seq;
	// the pointer stays.
	PointerConflict
)

// String names the outcome for logs.
func (o PointerOutcome) String() string {
	switch o {
	case PointerMoved:
		return "moved"
	case PointerRedelivered:
		return "redelivered"
	case PointerStale:
		return "stale"
	case PointerConflict:
		return "conflict"
	default:
		return "unknown"
	}
}

// DecidePointer compares a promotion (releaseID, seq) with the live pointer.
// Delivery order is not promotion order, so only a higher seq moves the
// pointer.
func DecidePointer(live Pointer, releaseID string, seq int64) PointerOutcome {
	switch {
	case live.IsZero(), seq > live.PromotionSeq:
		return PointerMoved
	case seq < live.PromotionSeq:
		return PointerStale
	case releaseID == live.ReleaseID:
		return PointerRedelivered
	default:
		return PointerConflict
	}
}
