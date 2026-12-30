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

// tableCheckResultDTO is the JSON shape of a table.check.completed:v1 payload:
// the leg's status and, per project (node_id names it), its Job's outcome and
// its answer for each table it was asked about.
type tableCheckResultDTO struct {
	ReleaseID     string                 `json:"release_id"`
	Status        string                 `json:"status"` // "ok" | "failed"
	PerNode       []tableCheckProjectDTO `json:"per_node"`
	ErrorDetail   string                 `json:"error_detail,omitempty"`
	RecipeRefused bool                   `json:"recipe_refused,omitempty"`
	// JobOutOfMemory is true when a table check Job was killed at its memory
	// limit.
	JobOutOfMemory bool `json:"job_out_of_memory,omitempty"`
}

type tableCheckProjectDTO struct {
	NodeID      string                  `json:"node_id"`
	Status      string                  `json:"status"`
	DBTLogURI   string                  `json:"dbt_log_uri,omitempty"`
	AttemptID   string                  `json:"attempt_id,omitempty"`
	DurationMS  int64                   `json:"duration_ms,omitempty"`
	ErrorDetail string                  `json:"error_detail,omitempty"`
	Tables      []pkgevents.TableAnswer `json:"tables"`
}

// toInput maps the decoded wire DTO to the handler's input.
func (d tableCheckResultDTO) toInput() handlers.HandleTableCheckResultInput {
	in := handlers.HandleTableCheckResultInput{
		ReleaseID:     d.ReleaseID,
		Status:        d.Status,
		ErrorDetail:   d.ErrorDetail,
		RecipeRefused: d.RecipeRefused, JobOutOfMemory: d.JobOutOfMemory,
	}
	for _, p := range d.PerNode {
		check := handlers.ProjectTableCheck{
			Project: p.NodeID, Status: p.Status, DBTLogURI: p.DBTLogURI, AttemptID: p.AttemptID, DurationMS: p.DurationMS,
			ErrorDetail: p.ErrorDetail,
			Tables:      make([]handlers.TableAnswer, len(p.Tables)),
		}
		for i, tb := range p.Tables {
			check.Tables[i] = handlers.TableAnswer{Schema: tb.Schema, Name: tb.Name, Present: tb.Present}
		}
		in.Projects = append(in.Projects, check)
	}
	return in
}

// NewTableCheckCompletedConsumer consumes table.check.completed:v1 and
// dispatches to handlers.HandleTableCheckResult (planning the candidate build
// or rejecting the release).
func NewTableCheckCompletedConsumer(rc *goredis.Client, deps *handlers.Deps, logger *slog.Logger) *pkgredis.StreamConsumer {
	return pkgredis.NewStreamConsumer(rc, streams.TableCheckCompletedV1,
		streams.ReleaseControllerTableCheckCompleted, newTableCheckCompletedHandler(deps, logger), logger)
}

// newTableCheckCompletedHandler returns the MessageHandler for
// table.check.completed:v1. A payload that cannot be decoded is a permanent
// failure: the handler returns events.ErrPermanent, so the consumer
// dead-letters it.
func newTableCheckCompletedHandler(deps *handlers.Deps, logger *slog.Logger) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		var dto tableCheckResultDTO
		if err := decodePayload(msg, &dto); err != nil {
			return fmt.Errorf("%w: %s decode: %v", pkgevents.ErrPermanent, streams.TableCheckCompletedV1, err)
		}
		if err := handlers.HandleTableCheckResult(ctx, deps, dto.toInput()); err != nil {
			return permanentOnCorruptTopology(err)
		}
		// A rejected release frees the queue for the next candidate; on success
		// the release stays active and this is a no-op.
		if err := handlers.AdvanceQueue(ctx, deps); err != nil {
			logger.Error("advance queue after table.check.completed", "error", err)
		}
		return nil
	}
}
