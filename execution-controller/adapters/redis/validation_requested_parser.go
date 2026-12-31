// execution-controller/adapters/redis/validation_requested_parser.go
package redis

import (
	"cmp"
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// validationRequestedDTO mirrors the flat JSON body release-controller emits
// in the "payload" field of a validation.requested:v1 message. Per-node
// identity arrives under the "unique_id" key.
type validationRequestedDTO struct {
	ReleaseID        string                    `json:"release_id"`
	Project          string                    `json:"project"`
	Fix              bool                      `json:"fix"`
	Mode             string                    `json:"mode"`
	Nodes            []validationRequestedNode `json:"nodes"`
	NodeIDsInOrder   []string                  `json:"node_ids_in_order"`
	ImageTags        map[string]string         `json:"image_tags"`
	CandidateSchema  string                    `json:"candidate_schema"`
	DBTFlags         []string                  `json:"dbt_flags"`
	SourceOverlayURI string                    `json:"source_overlay_uri"`
}

type validationRequestedNode struct {
	UniqueID             string   `json:"unique_id"`
	ProjectName          string   `json:"project_name"`
	NodeType             string   `json:"node_type"`
	SchemaName           string   `json:"schema_name"`
	TableName            string   `json:"table_name"`
	RelationName         string   `json:"relation_name"`
	ImageTag             string   `json:"image_tag"`
	ImageDigest          string   `json:"image_digest"`
	UpstreamNodeIDs      []string `json:"upstream_node_ids"`
	CandidateArtifactURI string   `json:"candidate_artifact_uri"`
	// CandidateTables is each [schema, relation] pair of the node's upstream
	// tables the release check built in the candidate schema.
	CandidateTables [][2]string `json:"candidate_tables"`
	ValidationOp    string      `json:"validation_op"`
	ProdSchema      string      `json:"prod_schema"`
	// ChangedByFix marks a node of a fix's release check that the fix changed.
	ChangedByFix bool `json:"changed_by_fix"`
	// ManifestUniqueID and OriginalFilePath are dbt's own unique id of a model
	// or snapshot the project's own dbt builds and the path of its file;
	// MemoryBytes and CPUMillicores are the memory and the CPU it asks for.
	// Absent for every other node.
	ManifestUniqueID string `json:"manifest_unique_id"`
	OriginalFilePath string `json:"original_file_path"`
	MemoryBytes      int64  `json:"memory_bytes"`
	CPUMillicores    int64  `json:"cpu_millicores"`
}

// ParseValidationRequested translates a validation.requested:v1 XMessage into
// a typed domain event. The wire format is the JSON body in the "payload"
// field beside an envelope whose tenant the event carries (matching the outbox
// publisher); outbox_entry_id rides alongside as provenance. An entry whose
// envelope names no tenant is an error.
//
// All errors are permanent (malformed input never becomes valid on retry); the
// binding wraps them with events.ErrPermanent so the consumer ACKs rather than
// redelivering forever.
func ParseValidationRequested(msg goredis.XMessage) (events.ValidationRequested, error) {
	tenantID, raw, err := legRequestBody(msg)
	if err != nil {
		return events.ValidationRequested{}, err
	}

	var dto validationRequestedDTO
	if err := json.Unmarshal(raw, &dto); err != nil {
		return events.ValidationRequested{}, fmt.Errorf("unmarshal payload: %w", err)
	}

	if dto.ReleaseID == "" {
		return events.ValidationRequested{}, fmt.Errorf("missing release_id")
	}
	if dto.Mode != "validation" {
		return events.ValidationRequested{},
			fmt.Errorf("unexpected mode %q (want %q)", dto.Mode, "validation")
	}
	if len(dto.Nodes) == 0 {
		return events.ValidationRequested{}, fmt.Errorf("nodes is empty: nothing to validate")
	}

	nodes := make([]events.ValidationNode, 0, len(dto.Nodes))
	nodeIDSet := make(map[string]struct{}, len(dto.Nodes))
	for i, n := range dto.Nodes {
		switch {
		case n.UniqueID == "":
			return events.ValidationRequested{}, fmt.Errorf("node[%d] missing unique_id", i)
		case pkg_model.NodeType(n.NodeType).IsExternal():
			return events.ValidationRequested{},
				fmt.Errorf("node[%d] (%s) is an unknown-external node: nothing builds it", i, n.UniqueID)
		case n.ProjectName == "":
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s) missing project_name", i, n.UniqueID)
		case n.SchemaName == "":
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s) missing schema_name", i, n.UniqueID)
		case n.TableName == "":
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s) missing table_name", i, n.UniqueID)
		case n.ImageTag == "":
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s) missing image_tag", i, n.UniqueID)
		case pkg_model.JobAmounts{MemoryBytes: n.MemoryBytes, CPUMillicores: n.CPUMillicores}.BelowZero():
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s) asks for a size below zero", i, n.UniqueID)
		}
		if err := pkg_model.ValidateImageDigest(n.ImageDigest); err != nil {
			return events.ValidationRequested{}, fmt.Errorf("node[%d] (%s): %w", i, n.UniqueID, err)
		}
		nodeType, err := pkg_model.ParseNodeType(n.NodeType)
		if err != nil {
			return events.ValidationRequested{},
				fmt.Errorf("node[%d] (%s) invalid node_type: %w", i, n.UniqueID, err)
		}
		node := events.ValidationNode{
			NodeID:      n.UniqueID,
			ProjectName: n.ProjectName,
			SchemaName:  n.SchemaName,
			// The validation Job builds and reads the relation dbt writes,
			// while every dbt command selects the node by the name dbt knows.
			TableName:            cmp.Or(n.RelationName, n.TableName),
			NodeType:             nodeType,
			ImageTag:             n.ImageTag,
			UpstreamNodeIDs:      n.UpstreamNodeIDs,
			CandidateArtifactURI: n.CandidateArtifactURI,
			CandidateTables:      n.CandidateTables,
			ValidationOp:         n.ValidationOp,
			ProdSchema:           n.ProdSchema,
			ChangedByFix:         n.ChangedByFix,
			ImageDigest:          n.ImageDigest,
			ManifestUniqueID:     n.ManifestUniqueID,
			OriginalFilePath:     n.OriginalFilePath,
			Asked:                pkg_model.JobAmounts{MemoryBytes: n.MemoryBytes, CPUMillicores: n.CPUMillicores},
		}
		if node.ManifestUniqueID != "" {
			node.DbtName = n.TableName
		}
		nodes = append(nodes, node)
		nodeIDSet[n.UniqueID] = struct{}{}
	}

	if err := validateNodeIDsMatch(nodeIDSet, dto.NodeIDsInOrder); err != nil {
		return events.ValidationRequested{}, err
	}

	// outbox_entry_id is the release-controller outbox row ID, carried as
	// provenance only. The binding does not dedup on it; dedup keys on a
	// deterministic release-derived UUID (see validationDedupKey). Absent or
	// empty → uuid.Nil. Present-but-malformed → permanent error.
	var outboxEntryID uuid.UUID
	if s := stringField(msg.Values, "outbox_entry_id"); s != "" {
		var err error
		outboxEntryID, err = uuid.Parse(s)
		if err != nil {
			return events.ValidationRequested{}, fmt.Errorf("invalid outbox_entry_id: %w", err)
		}
	}

	return events.ValidationRequested{
		TenantID:         tenantID,
		OutboxEntryID:    outboxEntryID,
		ReleaseID:        dto.ReleaseID,
		Project:          dto.Project,
		Fix:              dto.Fix,
		Mode:             dto.Mode,
		Nodes:            nodes,
		NodeIDsInOrder:   dto.NodeIDsInOrder,
		ImageTags:        dto.ImageTags,
		CandidateSchema:  dto.CandidateSchema,
		DBTFlags:         dto.DBTFlags,
		SourceOverlayURI: dto.SourceOverlayURI,
	}, nil
}

// validateNodeIDsMatch ensures the set of nodes[].unique_id equals the set of
// node_ids_in_order. A divergence means producer and consumer disagree on the
// validation closure — permanently bad input.
func validateNodeIDsMatch(nodeIDSet map[string]struct{}, order []string) error {
	if len(order) != len(nodeIDSet) {
		return fmt.Errorf("node_ids_in_order has %d entries but nodes has %d",
			len(order), len(nodeIDSet))
	}
	seen := make(map[string]struct{}, len(order))
	for _, id := range order {
		if _, ok := nodeIDSet[id]; !ok {
			return fmt.Errorf("node_ids_in_order references %q not present in nodes", id)
		}
		if _, dup := seen[id]; dup {
			return fmt.Errorf("node_ids_in_order has duplicate entry %q", id)
		}
		seen[id] = struct{}{}
	}
	return nil
}
