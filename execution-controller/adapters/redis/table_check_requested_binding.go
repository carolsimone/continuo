// execution-controller/adapters/redis/table_check_requested_binding.go
package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/handlers"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/messageprocessing"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// tableCheckDedupNamespace derives a deterministic outbox_entry_id keying
// table.check.requested:v1 dedup on the release rather than (message_id,
// stream_name). DO NOT CHANGE — a different value would re-dedup every
// previously processed release as fresh.
var tableCheckDedupNamespace = uuid.MustParse("3e9d5b17-6a42-4c8e-9f21-7b0a4d6c8e53")

// tableCheckDedupKey maps a release check, its tenant and its release, to the
// deterministic UUID used as the
// outbox_entry_id override in message_processing. A release asks one table
// check, so dedup is per release check: a redelivery (even with a fresh Redis
// message_id) collides on this key and is skipped, so each project's table
// check deployment is enqueued exactly once.
func tableCheckDedupKey(check model.ReleaseCheckKey) uuid.UUID {
	return uuid.NewSHA1(tableCheckDedupNamespace, []byte("table-check-requested:"+check.TenantID+"/"+check.ReleaseID))
}

// NewTableCheckRequestedBinding returns a pkg/redis.MessageHandler that parses
// each table.check.requested:v1 message, runs per-release dedup, and invokes
// TableCheckRequestedHandler inside a single Unit-of-Work transaction. The
// wire-stable stream name is sourced from pkg/streams
// (streams.TableCheckRequestedV1); no stream literal lives in this file.
//
// Errors are surfaced to the StreamConsumer so it can pick the right ACK
// policy: parse failures are wrapped with events.ErrPermanent (the consumer
// dead-letters the message), while handler/repository failures propagate as-is
// (the message is left pending for retry). On a duplicate the transaction is
// committed (empty txn) and nil is returned so the consumer ACKs.
func NewTableCheckRequestedBinding(
	uowFactory func() uow.UnitOfWork,
	handler *handlers.TableCheckRequestedHandler,
	logger *slog.Logger,
) pkgredis.MessageHandler {
	return func(ctx context.Context, msg goredis.XMessage) error {
		evt, err := ParseTableCheckRequested(msg)
		if err != nil {
			logger.Error("table.check.requested: parse failure", "message_id", msg.ID, "error", err)
			return fmt.Errorf("%w: %v", pkgevents.ErrPermanent, err)
		}

		payload, mErr := json.Marshal(msg.Values)
		if mErr != nil {
			payload = []byte("{}")
		}

		u := uowFactory()
		if err := u.Begin(ctx); err != nil {
			return fmt.Errorf("begin uow: %w", err)
		}
		committed := false
		defer func() {
			if !committed {
				if rbErr := u.Rollback(); rbErr != nil {
					logger.Error("table.check.requested: rollback failed",
						"message_id", msg.ID, "error", rbErr)
				}
			}
		}()

		dedupKey := tableCheckDedupKey(model.ReleaseCheckKey{TenantID: evt.TenantID, ReleaseID: evt.ReleaseID})
		msgProcID, dup, err := messageprocessing.DedupWithOutboxEntryID(
			ctx, u.MessageProcessingRepo(), logger,
			pkgredis.DedupMessageID(ctx, msg), streams.TableCheckRequestedV1, payload,
			&dedupKey,
		)
		if err != nil {
			return err
		}
		if dup {
			if err := u.Commit(); err != nil {
				return fmt.Errorf("commit dedup tx: %w", err)
			}
			committed = true
			return nil
		}

		if err := handler.Handle(ctx, u, evt, msgProcID); err != nil {
			if errors.Is(err, pkgevents.ErrPermanent) {
				logger.Error("table.check.requested: permanent handler error",
					"message_id", msg.ID, "error", err)
			} else {
				logger.Error("table.check.requested: transient handler error",
					"message_id", msg.ID, "error", err)
			}
			return err
		}
		if err := u.MessageProcessingRepo().UpdateState(ctx, msgProcID, messageprocessing.StateCompleted); err != nil {
			return fmt.Errorf("mark completed: %w", err)
		}
		if err := u.Commit(); err != nil {
			return fmt.Errorf("commit tx: %w", err)
		}
		committed = true
		return nil
	}
}
