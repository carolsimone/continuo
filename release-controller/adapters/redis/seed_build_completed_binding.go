package redis

import (
	"context"
	"fmt"
	"log/slog"

	pkgevents "github.com/carolsimone/continuo/pkg/events"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/carolsimone/continuo/release-controller/service/handlers"
	goredis "github.com/redis/go-redis/v9"
)

// seedBuildResultDTO is the JSON shape of a seed.build.completed:v1 payload.
// It carries the json tags for the aggregated seed-build outcome so the
// handler input stays tag-free.
type seedBuildResultDTO struct {
	ReleaseID   string               `json:"release_id"`
	Status      string               `json:"status"` // "ok" | "failed"
	PerNode     []stageNodeResultDTO `json:"per_node"`
	ErrorDetail string               `json:"error_detail,omitempty"`
	// CandidateSchemaNotCreated is true when no seed ran because the
	// candidate schema could not be created.
	CandidateSchemaNotCreated bool `json:"candidate_schema_not_created,omitempty"`
	// RecipeRefused is true when the worker refused the recipe of a seed's
	// Job, or of the schema Job, before it ran.
	RecipeRefused bool `json:"recipe_refused,omitempty"`
	// JobOutOfMemory is true when a container of a seed's Job, or of the schema
	// Job, was killed at its memory limit.
	JobOutOfMemory bool `json:"job_out_of_memory,omitempty"`
}

// toInput maps the decoded wire DTO to the handler's input.
func (d seedBuildResultDTO) toInput() handlers.HandleSeedBuildResultInput {
	return handlers.HandleSeedBuildResultInput{
		ReleaseID:   d.ReleaseID,
		Status:      d.Status,
		PerNode:     stageNodeResultsToInput(d.PerNode),
		ErrorDetail: d.ErrorDetail,

		CandidateSchemaNotCreated: d.CandidateSchemaNotCreated,
		RecipeRefused:             d.RecipeRefused,
		JobOutOfMemory:            d.JobOutOfMemory,
	}
}

// NewSeedBuildCompletedConsumer consumes seed.build.completed:v1 and dispatches to
// handlers.HandleSeedBuildResult (advancing to validation.requested or rejecting).
func NewSeedBuildCompletedConsumer(rc *goredis.Client, deps *handlers.Deps, logger *slog.Logger) *pkgredis.StreamConsumer {
	return pkgredis.NewStreamConsumer(rc, streams.SeedBuildCompletedV1,
		streams.ReleaseControllerSeedBuildCompleted, newSeedBuildCompletedHandler(deps, logger), logger)
}

// newSeedBuildCompletedHandler returns the MessageHandler for
// seed.build.completed:v1. A payload that cannot be decoded is a permanent
// failure: the handler returns events.ErrPermanent, so the consumer
// dead-letters it.
func newSeedBuildCompletedHandler(deps *handlers.Deps, logger *slog.Logger) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		var dto seedBuildResultDTO
		if err := decodePayload(msg, &dto); err != nil {
			return fmt.Errorf("%w: %s decode: %v", pkgevents.ErrPermanent, streams.SeedBuildCompletedV1, err)
		}
		if err := handlers.HandleSeedBuildResult(ctx, deps, dto.toInput()); err != nil {
			return permanentOnCorruptTopology(err)
		}
		// Advance the queue after every seed-build result. On the success path the
		// release stays active (Validating or promoted), so this is a no-op. On the
		// failure path the release was just Rejected, so this unblocks the next
		// queued candidate.
		if err := handlers.AdvanceQueue(ctx, deps); err != nil {
			logger.Error("advance queue after seed.build.completed", "error", err)
			// Non-fatal: the periodic trigger in main.go will eventually advance
			// the queue; do not fail the ACK for this release.
		}
		return nil
	}
}
