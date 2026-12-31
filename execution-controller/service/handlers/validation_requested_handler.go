// execution-controller/service/handlers/validation_requested_handler.go
package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/events"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/google/uuid"
)

// ValidationRequestedHandler processes validation.requested:v1 events by
// enqueuing one validation Deployment per node in the request. A single
// inbound message carries every node for a release; the handler is pure
// orchestration — it never parses JSON, manages the transaction, or runs dedup
// (dedup is binding-level, keyed per-release on a deterministic outbox_entry_id).
type ValidationRequestedHandler struct {
	logger  *slog.Logger
	schemas CandidateSchemas
}

// NewValidationRequestedHandler constructs the handler. schemas writes the
// schema Job that creates the release's candidate schema.
func NewValidationRequestedHandler(logger *slog.Logger, schemas CandidateSchemas) *ValidationRequestedHandler {
	return &ValidationRequestedHandler{logger: logger, schemas: schemas}
}

// Handle enqueues one validation deployment row per node and, when the
// request names a candidate schema, holds every row behind its gate and
// writes the first try of the schema Job that creates that schema, which
// waits for the dispatcher's claim, all in u's transaction: no transaction
// waits for the schema Job. msgProcID is the binding-layer dedup row's UUID (from
// message_processing); it is stored as message_processing_id on every
// enqueued row for provenance.
func (h *ValidationRequestedHandler) Handle(
	ctx context.Context,
	u uow.UnitOfWork,
	evt events.ValidationRequested,
	msgProcID uuid.UUID,
) error {
	now := time.Now()
	project, err := releasingProject(ctx, u, evt.Project, evt.ReleaseCheck())
	if err != nil {
		return err
	}
	for _, n := range evt.Nodes {
		jobName := BuildValidationJobName(evt.ReleaseID, n.NodeID)
		cmd := command.ValidationDeployTask{
			TenantID:             evt.TenantID,
			ReleaseID:            evt.ReleaseID,
			NodeID:               n.NodeID,
			ProjectName:          n.ProjectName,
			ReleaseProject:       project,
			Fix:                  evt.Fix,
			SchemaName:           n.SchemaName,
			TableName:            n.TableName,
			NodeType:             string(n.NodeType),
			ImageTag:             n.ImageTag,
			JobName:              jobName,
			CandidateSchema:      evt.CandidateSchema,
			UpstreamNodeIDs:      n.UpstreamNodeIDs,
			CandidateArtifactURI: n.CandidateArtifactURI,
			CandidateTables:      n.CandidateTables,
			ValidationOp:         n.ValidationOp,
			ProdSchema:           n.ProdSchema,
			ChangedByFix:         n.ChangedByFix,
			ImageDigest:          n.ImageDigest,
			ManifestUniqueID:     n.ManifestUniqueID,
			OriginalFilePath:     n.OriginalFilePath,
			DbtName:              n.DbtName,
			SourceOverlayURI:     fixOverlayOf(n.ProjectName, project, evt.SourceOverlayURI),
			Asked:                n.Asked,
		}
		gated := evt.CandidateSchema != ""
		if err := createValidationDeployment(ctx, u, cmd, msgProcID, now, len(n.UpstreamNodeIDs) > 0, gated); err != nil {
			return fmt.Errorf("enqueue validation node %s: %w", n.NodeID, err)
		}
	}
	h.logger.Info("enqueued validation deployments",
		"release_id", evt.ReleaseID, "node_count", len(evt.Nodes))
	return createCandidateSchema(ctx, u, h.schemas, evt.ReleaseCheck(), project, evt.CandidateSchema, model.ModeValidation)
}

// createValidationDeployment writes one validation Deployment aggregate to the
// deployments command queue through the UoW deployments repo.
// hasUpstreams sets the initial status: true starts the deployment as blocked
// (intra-project upstreams must complete first), false as pending (root node,
// immediately dispatchable); gated holds it behind its leg's gate until the
// candidate schema exists, which then queues it the same way. msgProcID is stored for provenance; pass uuid.Nil
// when no inbound trigger applies.
func createValidationDeployment(
	ctx context.Context,
	u uow.UnitOfWork,
	cmd command.ValidationDeployTask,
	msgProcID uuid.UUID,
	now time.Time,
	hasUpstreams, gated bool,
) error {
	var procID *uuid.UUID
	if msgProcID != uuid.Nil {
		id := msgProcID
		procID = &id
	}
	d := model.NewValidationDeployment(cmd, procID, now, hasUpstreams)
	if gated {
		if err := d.HoldForSchema(); err != nil {
			return err
		}
	}
	if err := u.DeploymentsRepo().Add(ctx, d); err != nil {
		return fmt.Errorf("add validation deployment: %w", err)
	}
	return nil
}

// nonK8sChar matches any character that is not a lowercase RFC1123 label
// character. dbt unique_ids and release IDs are lowercased before this runs,
// so the class only needs lowercase alphanumerics and the hyphen.
var nonK8sChar = regexp.MustCompile(`[^a-z0-9-]`)

// jobNameMaxLen is the RFC1123 label / K8s Job name limit.
const jobNameMaxLen = 63

// BuildValidationJobName derives a deterministic, RFC1123-valid (<=63 char) K8s
// Job name from (release_id, node_id):
//
//	validate-<release_sanitized>-<node_sanitized>-<8hex>
//
// release_id and node_id (a dbt unique_id such as "model.shop.orders") are
// lowercased, then every non [a-z0-9-] character is replaced with '-'. An
// 8-hex-char tail of sha256(release_id\x00node_id) keeps the name unique and
// stable. The 8-hex tail (plus its leading '-') is reserved before truncation,
// so the human-readable segment is shortened rather than the hash — two nodes
// whose names diverge only past the limit still produce distinct Job names. The
// result is trimmed of leading/trailing '-' so it is always a valid RFC1123
// label; the hash tail is pure hex, so it never introduces a trailing '-', and
// the "validate" literal anchors a valid label even when both inputs sanitize
// away to nothing.
func BuildValidationJobName(releaseID, nodeID string) string {
	sanitize := func(s string) string {
		return nonK8sChar.ReplaceAllString(strings.ToLower(s), "-")
	}
	hash := sha256.Sum256([]byte(releaseID + "\x00" + nodeID))
	tail := hex.EncodeToString(hash[:4]) // 8 hex chars

	prefix := "validate-" + sanitize(releaseID) + "-" + sanitize(nodeID)
	// Reserve room for "-" + tail so truncation never eats the hash.
	if budget := jobNameMaxLen - len(tail) - 1; len(prefix) > budget {
		prefix = prefix[:budget]
	}
	name := strings.Trim(prefix, "-") + "-" + tail
	return strings.Trim(name, "-")
}
