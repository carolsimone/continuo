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

// NewMaxJobSizeToldConsumer consumes worker.max_job_size.told:v1 and dispatches
// to handlers.HandleMaxJobSizeTold, which keeps the tenant's maximum Job size.
func NewMaxJobSizeToldConsumer(rc *goredis.Client, deps *handlers.Deps, logger *slog.Logger) *pkgredis.StreamConsumer {
	return pkgredis.NewStreamConsumer(rc, streams.WorkerMaxJobSizeToldV1,
		streams.ReleaseControllerWorkerMaxJobSizeTold, newMaxJobSizeToldHandler(deps), logger)
}

// newMaxJobSizeToldHandler returns the MessageHandler for
// worker.max_job_size.told:v1. An entry that cannot be decoded is a permanent
// failure: the handler returns events.ErrPermanent, so the consumer
// dead-letters it.
func newMaxJobSizeToldHandler(deps *handlers.Deps) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		env, told, err := pkgevents.DecodeMaxJobSizeTold(stringFields(msg.Values))
		if err != nil {
			return fmt.Errorf("%w: %s decode: %v", pkgevents.ErrPermanent, streams.WorkerMaxJobSizeToldV1, err)
		}
		return handlers.HandleMaxJobSizeTold(ctx, deps, handlers.HandleMaxJobSizeToldInput{
			TenantID: env.TenantID, ToldAt: told.ToldAt, MaxJobSizes: told.MaxJobSizes,
		})
	}
}
