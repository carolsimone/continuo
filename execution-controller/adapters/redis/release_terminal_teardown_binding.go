// execution-controller/adapters/redis/release_terminal_teardown_binding.go
package redis

import (
	"context"
	"encoding/json"
	"log/slog"

	"fmt"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/carolsimone/continuo/pkg/events"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

// SchemaDrop has the candidate schema of the release check check (of a
// release, or of a fix) dropped: it writes the drop, handed to the worker,
// and returns once that is committed, never waiting for the drop itself
// (NewSchemaDrop).
type SchemaDrop func(ctx context.Context, check model.ReleaseCheckKey, schema string) error

// NewSchemaDrop returns the SchemaDrop that writes the drop in a transaction
// of its own through teardown.
func NewSchemaDrop(uowFactory func() uow.UnitOfWork, teardown *handlers.SchemaTeardownHandler) SchemaDrop {
	return func(ctx context.Context, check model.ReleaseCheckKey, schema string) error {
		u := uowFactory()
		if err := u.Begin(ctx); err != nil {
			return fmt.Errorf("begin uow: %w", err)
		}
		if err := teardown.Handle(ctx, u, check, schema); err != nil {
			_ = u.Rollback()
			return err
		}
		return u.Commit()
	}
}

// dropSchema has candidateSchema, the candidate schema of the release check
// of releaseID of the tenant msg names, dropped once a teardown stream
// (release.rejected:v1, release.promoted:v1, release_check.finished:v1 or
// validation.result:v1) names it; a message that names none drops nothing.
// A message whose envelope names no tenant, as release-controller writes
// release.rejected:v1 and release_check.finished:v1, is the tenant default's
// (pkgredis.TenantOf).
// A drop that cannot be written is returned, so the message is delivered
// again; the drop itself, which the worker runs, is tried again later when it
// fails.
//
// label is a short human-readable name used only in log messages (e.g.
// "release-rejected teardown"); it must not be a raw stream-name literal — pass
// a descriptive tag instead so the no-inlined-stream-names lint stays green.
func dropSchema(ctx context.Context, drop SchemaDrop, logger *slog.Logger, label string, msg goredis.XMessage, releaseID, candidateSchema string) error {
	check := model.ReleaseCheckKey{TenantID: pkgredis.TenantOf(msg), ReleaseID: releaseID}
	if candidateSchema == "" {
		logger.Info("teardown: no candidate_schema, skipping", "binding", label, "tenant", check.TenantID, "release_id", releaseID)
		return nil
	}
	if err := drop(ctx, check, candidateSchema); err != nil {
		return fmt.Errorf("%s: write the drop of candidate schema %s: %w", label, candidateSchema, err)
	}
	return nil
}

// NewReleaseRejectedTeardownBinding returns a pkg/redis.MessageHandler that
// consumes release.rejected:v1 and has the release's candidate schema
// dropped if it names one. It backs up the kind-neutral
// release_check.finished:v1 teardown for a terminal that reached
// execution-controller without one. Mirrors NewValidationResultTeardownBinding's terminal-row teardown
// for the failed seed-build path. A missing or unparseable payload is logged
// and acknowledged.
func NewReleaseRejectedTeardownBinding(drop SchemaDrop, logger *slog.Logger) pkgredis.MessageHandler {
	const label = "release-rejected teardown"
	return func(ctx context.Context, msg goredis.XMessage) error {
		raw := stringField(msg.Values, "payload")
		if raw == "" {
			logger.Warn("release terminal teardown: missing payload",
				"binding", label, "message_id", msg.ID)
			return nil
		}
		var dto struct {
			ReleaseID       string `json:"release_id"`
			CandidateSchema string `json:"candidate_schema"`
		}
		if err := json.Unmarshal([]byte(raw), &dto); err != nil {
			logger.Warn("release terminal teardown: bad payload",
				"binding", label, "message_id", msg.ID, "error", err)
			return nil
		}
		return dropSchema(ctx, drop, logger, label, msg, dto.ReleaseID, dto.CandidateSchema)
	}
}

// NewReleasePromotedTeardownBinding returns a pkg/redis.MessageHandler that
// consumes release.promoted:v1 and has the release's candidate schema
// dropped. It reads release_id and candidate_schema from the envelope payload
// and nothing else. A real promotion names its candidate schema: for a normal
// validation release the drop the validation.result:v1 terminal row asked for
// came first, and for the seed-only zero-validation path this is the live
// teardown.
// A topology announced with announce-topology names none, so nothing is
// dropped. An entry without a readable envelope is logged and acknowledged,
// like an unreadable release.rejected:v1 payload: the teardown never
// dead-letters.
func NewReleasePromotedTeardownBinding(drop SchemaDrop, logger *slog.Logger) pkgredis.MessageHandler {
	const label = "release-promoted teardown"
	return func(ctx context.Context, msg goredis.XMessage) error {
		_, p, err := events.DecodeReleasePromoted(stringFields(msg.Values))
		if err != nil {
			logger.Warn("release terminal teardown: unreadable entry",
				"binding", label, "message_id", msg.ID, "error", err)
			return nil
		}
		return dropSchema(ctx, drop, logger, label, msg, p.ReleaseID, p.CandidateSchema)
	}
}

// stringFields returns the entry's string-valued fields, the form the
// pkg/events envelope decoders read.
func stringFields(values map[string]any) map[string]string {
	out := make(map[string]string, len(values))
	for k, v := range values {
		if s, ok := v.(string); ok {
			out[k] = s
		}
	}
	return out
}
