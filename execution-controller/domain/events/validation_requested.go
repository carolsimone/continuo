// execution-controller/domain/events/validation_requested.go
package events

import (
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// ValidationNode is one entry in a ValidationRequested.Nodes slice — the
// flat, per-node spec execution-controller needs to enqueue one candidate
// validation deployment.
//
// NodeID carries the dbt unique_id of the node (the producer emits it under
// the per-node "unique_id" key). It is the node's identity throughout the
// execution-controller: the K8s Job name, the deployments.node_id column, and
// the (release_id, node_id) lookup key all derive from this value.
//
// UpstreamNodeIDs lists the dbt unique_ids of in-set nodes (intra- AND
// cross-project) that must complete successfully before this node may be
// dispatched. An empty slice means the node is a root and can be dispatched
// immediately.
//
// CandidateArtifactURI is an S3 URI (s3://bucket/key) pointing to the object
// the node's validation Job reads to build the node as an empty table in the
// candidate schema: for a dbt node the compiled SQL its project's compile Job
// stored, for a python node the validation spec. Which shape it is follows
// from NodeType. The worker stages it into the Job's pod for the runtime
// container, which points each table of CandidateTables at the
// candidate schema and builds the node without a dbt recompile. Empty for seed
// nodes (unchanged seeds are built from prod; new/changed seeds are
// pre-built).
type ValidationNode struct {
	NodeID      string // dbt unique_id
	ProjectName string
	SchemaName  string
	TableName   string
	NodeType    pkg_model.NodeType
	ImageTag    string
	// ImageDigest is the digest of the team image, when the release named one.
	ImageDigest          string
	UpstreamNodeIDs      []string
	CandidateArtifactURI string
	// CandidateTables are the [schema, relation] pairs of the node's upstream
	// tables the release check built in the candidate schema; the validation
	// runtime points each of them at the candidate schema in the node's SQL.
	CandidateTables [][2]string
	// ValidationOp selects the runner operation for this node, a value of the
	// validation_op vocabulary (pkg/domain/model.ValidationOp):
	// build_from_sql, build_from_columns, check_binds, check_seed or
	// build_from_prod; an empty op runs build_from_sql. ProdSchema is the source schema for
	// build_from_prod (empty otherwise). Set per node by release-controller
	// from the changed-closure membership.
	ValidationOp string
	ProdSchema   string
	// ChangedByFix is true for a node a fix's release check builds from the
	// code the fix changed: its Job runs the fix's code with the releasing
	// project's verify login, as does the Job of any node whose project's dbt
	// loads the fix's files (SourceOverlayURI). Every other node's Job runs with
	// the login of ProjectName, the project the node belongs to.
	ChangedByFix bool
	// ManifestUniqueID, OriginalFilePath and DbtName are dbt's own names of a
	// model or snapshot the project's own dbt builds: its unique id, the path of
	// its file in its project (or package) and the name --select takes, which
	// differs from TableName when the node sets an alias. The first two are
	// empty for every other node, and when an earlier release-controller sent
	// the request.
	ManifestUniqueID string
	OriginalFilePath string
	DbtName          string
	// Asked is the memory and the CPU such a node asks for its Jobs; zero when
	// it asks for none.
	Asked pkg_model.JobAmounts
}

// ValidationRequested is the parsed validation.requested:v1 stream payload —
// a typed, in-process representation of a candidate-release validation request
// emitted by release-controller. execution-controller enqueues one validation
// deployment per node in Nodes.
//
// OutboxEntryID is the release-controller outbox row ID, carried through as
// the message_processing_id provenance field on execution-controller's outbox row.
// Zero value (uuid.Nil) means the inbound message did not carry the field;
// dedup then relies solely on the shared (msg.ID, stream_name) layer.
//
// NodeIDsInOrder lists the same dbt unique_ids as Nodes[].NodeID, in
// topological order. The parser guarantees the two agree as a set.
//
// TenantID is the tenant of the request's envelope: the tenant the leg runs
// for, which its deployments are stored under and its results published under.
type ValidationRequested struct {
	TenantID      string
	OutboxEntryID uuid.UUID
	ReleaseID     string
	// Project is the project the release check releases, whose roles the
	// schema Jobs and the Jobs that run the fix's code run with; every other
	// node's Job runs with the roles of its own ProjectName. Fix is true for a
	// fix's release check, whose Jobs that run the fix's code run with the
	// releasing project's verify login. Empty when the request names none:
	// the handler then takes the project of the release's compile.
	Project         string
	Fix             bool
	Mode            string
	Nodes           []ValidationNode
	NodeIDsInOrder  []string
	ImageTags       map[string]string
	CandidateSchema string
	DBTFlags        []string
	// SourceOverlayURI locates the proposed source files of a fix's release
	// check, which the Job of each model or snapshot of Project lays over the
	// project before the project's own dbt builds it; empty for a candidate
	// release.
	SourceOverlayURI string
}
