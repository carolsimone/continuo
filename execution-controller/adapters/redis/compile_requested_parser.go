// execution-controller/adapters/redis/compile_requested_parser.go
package redis

import (
	"encoding/json"
	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// compileRequestedDTO mirrors the flat JSON body release-controller emits in
// the "payload" field of a compile.requested:v1 message.
type compileRequestedDTO struct {
	ReleaseID        string `json:"release_id"`
	Project          string `json:"project"`
	ImageTag         string `json:"image_tag"`
	ImageDigest      string `json:"image_digest"`
	Bucket           string `json:"bucket"`
	CandidateSchema  string `json:"candidate_schema"`
	SourceOverlayURI string `json:"source_overlay_uri"`
	Fix              bool   `json:"fix"`
}

// ParseCompileRequested translates a compile.requested:v1 XMessage into a
// typed domain event. All required fields (release_id, project, image_tag,
// bucket) must be present; any absence is a permanent parse error, and so is
// an image_digest that is not an image digest. The event
// carries the tenant of the entry's envelope, and an entry whose envelope names
// no tenant is an error.
//
// All errors are permanent (malformed input never becomes valid on retry); the
// binding wraps them with events.ErrPermanent so the consumer ACKs rather than
// redelivering forever.
func ParseCompileRequested(msg goredis.XMessage) (events.CompileRequested, error) {
	tenantID, raw, err := legRequestBody(msg)
	if err != nil {
		return events.CompileRequested{}, err
	}

	var dto compileRequestedDTO
	if err := json.Unmarshal(raw, &dto); err != nil {
		return events.CompileRequested{}, fmt.Errorf("unmarshal payload: %w", err)
	}

	switch {
	case dto.ReleaseID == "":
		return events.CompileRequested{}, fmt.Errorf("missing release_id")
	case dto.Project == "":
		return events.CompileRequested{}, fmt.Errorf("missing project")
	case dto.ImageTag == "":
		return events.CompileRequested{}, fmt.Errorf("missing image_tag")
	case dto.Bucket == "":
		return events.CompileRequested{}, fmt.Errorf("missing bucket")
	}
	if err := pkg_model.ValidateImageDigest(dto.ImageDigest); err != nil {
		return events.CompileRequested{}, err
	}

	var outboxEntryID uuid.UUID
	if s := stringField(msg.Values, "outbox_entry_id"); s != "" {
		var err error
		outboxEntryID, err = uuid.Parse(s)
		if err != nil {
			return events.CompileRequested{}, fmt.Errorf("invalid outbox_entry_id: %w", err)
		}
	}

	return events.CompileRequested{
		TenantID:         tenantID,
		OutboxEntryID:    outboxEntryID,
		ReleaseID:        dto.ReleaseID,
		Project:          dto.Project,
		ImageTag:         dto.ImageTag,
		ImageDigest:      dto.ImageDigest,
		Bucket:           dto.Bucket,
		CandidateSchema:  dto.CandidateSchema,
		SourceOverlayURI: dto.SourceOverlayURI,
		Fix:              dto.Fix,
	}, nil
}
