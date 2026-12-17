package redis

import (
	"context"
	"encoding/json"
	"log/slog"

	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

// NewReleaseCheckFinishedTeardownBinding returns a pkg/redis.MessageHandler
// that consumes release_check.finished:v1 — emitted by release-controller for
// every terminal decision of every release check, a candidate release's or a
// fix's alike — and has the check's candidate schema dropped (drop).
// Validation builds are --empty, so the schema is disposable whatever the
// outcome. For a check that reached the validation leg the drop the
// validation.result:v1 terminal row asked for is usually under way or done,
// and this one is skipped or a no-op; for a check that ended before or
// without that leg — a seed-build failure, a seed-only pass — this is the
// drop that actually reclaims the schema.
//
// An unreadable payload is logged and acknowledged; a drop that cannot be
// written is returned, so the message is delivered again.
func NewReleaseCheckFinishedTeardownBinding(drop SchemaDrop, logger *slog.Logger) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		raw := stringField(msg.Values, "payload")
		if raw == "" {
			logger.Warn("release check teardown: missing payload", "message_id", msg.ID)
			return nil
		}
		var dto struct {
			CheckID         string `json:"check_id"`
			CheckKind       string `json:"check_kind"`
			Outcome         string `json:"outcome"`
			CandidateSchema string `json:"candidate_schema"`
		}
		if err := json.Unmarshal([]byte(raw), &dto); err != nil {
			logger.Warn("release check teardown: bad payload", "message_id", msg.ID, "error", err)
			return nil
		}
		return dropSchema(ctx, drop, logger, "release check teardown", msg, dto.CheckID, dto.CandidateSchema)
	}
}
