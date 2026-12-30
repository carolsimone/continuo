// execution-controller/adapters/redis/seed_build_requested_parser.go
package redis

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// seedBuildRequestedDTO mirrors the flat JSON body release-controller emits in
// the "payload" field of a seed.build.requested:v1 message.
type seedBuildRequestedDTO struct {
	ReleaseID        string             `json:"release_id"`
	Project          string             `json:"project"`
	Fix              bool               `json:"fix"`
	Mode             string             `json:"mode"`
	Seeds            []seedBuildNodeDTO `json:"seeds"`
	SeedIDsInOrder   []string           `json:"seed_ids_in_order"`
	ImageTags        map[string]string  `json:"image_tags"`
	CandidateSchema  string             `json:"candidate_schema"`
	SourceOverlayURI string             `json:"source_overlay_uri"`
}

type seedBuildNodeDTO struct {
	UniqueID    string `json:"unique_id"`
	ProjectName string `json:"project_name"`
	NodeType    string `json:"node_type"`
	SchemaName  string `json:"schema_name"`
	TableName   string `json:"table_name"`
	ImageTag    string `json:"image_tag"`
	ImageDigest string `json:"image_digest"`
	// DependentsCheck is present only on a seed whose release noticed a reload.
	DependentsCheck *pkgevents.DependentsCheck `json:"dependents_check,omitempty"`
	// ChangedByFix marks a seed a fix's release check builds from the code
	// the fix changed.
	ChangedByFix bool `json:"changed_by_fix,omitempty"`
	// MemoryBytes and CPUMillicores are the memory and the CPU the seed's
	// contract asks for its Jobs; absent for one it does not ask for.
	MemoryBytes   int64 `json:"memory_bytes,omitempty"`
	CPUMillicores int64 `json:"cpu_millicores,omitempty"`
}

// ParseSeedBuildRequested translates a seed.build.requested:v1 XMessage into a
// typed domain event. Seeds have no upstream_node_ids or candidate_artifact_uri;
// each seed's node_type must be "dbt-seed". The event carries the tenant of the
// entry's envelope, and an entry whose envelope names no tenant is an error.
//
// All errors are permanent (malformed input never becomes valid on retry); the
// binding wraps them with events.ErrPermanent so the consumer ACKs rather than
// redelivering forever.
func ParseSeedBuildRequested(msg goredis.XMessage) (events.SeedBuildRequested, error) {
	tenantID, raw, err := legRequestBody(msg)
	if err != nil {
		return events.SeedBuildRequested{}, err
	}

	var dto seedBuildRequestedDTO
	if err := json.Unmarshal(raw, &dto); err != nil {
		return events.SeedBuildRequested{}, fmt.Errorf("unmarshal payload: %w", err)
	}

	if dto.ReleaseID == "" {
		return events.SeedBuildRequested{}, fmt.Errorf("missing release_id")
	}
	if dto.Mode != "seed_build" {
		return events.SeedBuildRequested{},
			fmt.Errorf("unexpected mode %q (want %q)", dto.Mode, "seed_build")
	}
	if len(dto.Seeds) == 0 {
		return events.SeedBuildRequested{}, fmt.Errorf("seeds is empty: nothing to build")
	}

	seeds := make([]events.SeedBuildNode, 0, len(dto.Seeds))
	seedIDSet := make(map[string]struct{}, len(dto.Seeds))
	for i, s := range dto.Seeds {
		switch {
		case s.UniqueID == "":
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] missing unique_id", i)
		case pkg_model.NodeType(s.NodeType).IsExternal():
			return events.SeedBuildRequested{},
				fmt.Errorf("seed[%d] (%s) is an unknown-external node: nothing builds it", i, s.UniqueID)
		case s.ProjectName == "":
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s) missing project_name", i, s.UniqueID)
		case s.SchemaName == "":
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s) missing schema_name", i, s.UniqueID)
		case s.TableName == "":
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s) missing table_name", i, s.UniqueID)
		case s.ImageTag == "":
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s) missing image_tag", i, s.UniqueID)
		case pkg_model.JobAmounts{MemoryBytes: s.MemoryBytes, CPUMillicores: s.CPUMillicores}.BelowZero():
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s) asks for a size below zero", i, s.UniqueID)
		}
		if err := pkg_model.ValidateImageDigest(s.ImageDigest); err != nil {
			return events.SeedBuildRequested{}, fmt.Errorf("seed[%d] (%s): %w", i, s.UniqueID, err)
		}
		nodeType, err := pkg_model.ParseNodeType(s.NodeType)
		if err != nil {
			return events.SeedBuildRequested{},
				fmt.Errorf("seed[%d] (%s) invalid node_type: %w", i, s.UniqueID, err)
		}
		if nodeType != pkg_model.NodeTypeDbtSeed {
			return events.SeedBuildRequested{},
				fmt.Errorf("seed[%d] (%s) node_type %q must be %q in seed build event",
					i, s.UniqueID, s.NodeType, string(pkg_model.NodeTypeDbtSeed))
		}
		seeds = append(seeds, events.SeedBuildNode{
			NodeID:          s.UniqueID,
			ProjectName:     s.ProjectName,
			SchemaName:      s.SchemaName,
			TableName:       s.TableName,
			NodeType:        nodeType,
			ImageTag:        s.ImageTag,
			ImageDigest:     s.ImageDigest,
			DependentsCheck: s.DependentsCheck.ToDomain(),
			ChangedByFix:    s.ChangedByFix,
			Asked:           pkg_model.JobAmounts{MemoryBytes: s.MemoryBytes, CPUMillicores: s.CPUMillicores},
		})
		seedIDSet[s.UniqueID] = struct{}{}
	}

	if err := validateNodeIDsMatch(seedIDSet, dto.SeedIDsInOrder); err != nil {
		return events.SeedBuildRequested{}, err
	}

	var outboxEntryID uuid.UUID
	if s := stringField(msg.Values, "outbox_entry_id"); s != "" {
		var err error
		outboxEntryID, err = uuid.Parse(s)
		if err != nil {
			return events.SeedBuildRequested{}, fmt.Errorf("invalid outbox_entry_id: %w", err)
		}
	}

	return events.SeedBuildRequested{
		TenantID:         tenantID,
		OutboxEntryID:    outboxEntryID,
		ReleaseID:        dto.ReleaseID,
		Project:          dto.Project,
		Fix:              dto.Fix,
		Mode:             dto.Mode,
		Seeds:            seeds,
		SeedIDsInOrder:   dto.SeedIDsInOrder,
		ImageTags:        dto.ImageTags,
		CandidateSchema:  dto.CandidateSchema,
		SourceOverlayURI: dto.SourceOverlayURI,
	}, nil
}
