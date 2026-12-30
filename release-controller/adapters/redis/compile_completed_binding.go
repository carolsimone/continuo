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

// compileResultDTO is the JSON shape of a compile.completed:v1 payload. It
// carries the json tags for the aggregated compile outcome so the handler
// input stays tag-free.
type compileResultDTO struct {
	ReleaseID   string               `json:"release_id"`
	Status      string               `json:"status"` // "ok" | "failed"
	PerNode     []stageNodeResultDTO `json:"per_node"`
	ErrorDetail string               `json:"error_detail,omitempty"`
	// RecipeRefused is true when the worker refused the compile's recipe
	// before its Job ran.
	RecipeRefused bool `json:"recipe_refused,omitempty"`
	// JobOutOfMemory is true when a container of the compile Job was killed at
	// its memory limit.
	JobOutOfMemory bool `json:"job_out_of_memory,omitempty"`
}

// toInput maps the decoded wire DTO to the handler's input.
func (d compileResultDTO) toInput() handlers.HandleCompileResultInput {
	return handlers.HandleCompileResultInput{
		ReleaseID:     d.ReleaseID,
		Status:        d.Status,
		PerNode:       stageNodeResultsToInput(d.PerNode),
		ErrorDetail:   d.ErrorDetail,
		RecipeRefused: d.RecipeRefused, JobOutOfMemory: d.JobOutOfMemory,
	}
}

// NewCompileCompletedConsumer consumes compile.completed:v1 and dispatches to
// handlers.HandleCompileResult (advancing to release.requested or rejecting).
func NewCompileCompletedConsumer(rc *goredis.Client, deps *handlers.Deps, logger *slog.Logger) *pkgredis.StreamConsumer {
	return pkgredis.NewStreamConsumer(rc, streams.CompileCompletedV1,
		streams.ReleaseControllerCompileCompleted, newCompileCompletedHandler(deps, logger), logger)
}

// newCompileCompletedHandler returns the MessageHandler for compile.completed:v1.
// A payload that cannot be decoded is a permanent failure: the handler returns
// events.ErrPermanent, so the consumer dead-letters it.
func newCompileCompletedHandler(deps *handlers.Deps, logger *slog.Logger) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		var dto compileResultDTO
		if err := decodePayload(msg, &dto); err != nil {
			return fmt.Errorf("%w: %s decode: %v", pkgevents.ErrPermanent, streams.CompileCompletedV1, err)
		}
		if err := handlers.HandleCompileResult(ctx, deps, dto.toInput()); err != nil {
			return err
		}
		// Advance the queue after every compile result. On the success path the
		// release stays active (Parsing → will receive release.parsed),
		// so this is a no-op. On the failure path the release was just Rejected,
		// so this unblocks the next queued candidate.
		if err := handlers.AdvanceQueue(ctx, deps); err != nil {
			logger.Error("advance queue after compile.completed", "error", err)
			// Non-fatal: the periodic trigger in main.go will eventually advance
			// the queue; do not fail the ACK for this release.
		}
		return nil
	}
}
