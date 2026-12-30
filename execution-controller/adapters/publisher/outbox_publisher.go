package publisher

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"

	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
)

// producer names execution-controller as the producer of the enveloped
// events it publishes.
const producer = "execution-controller"

// OutboxPublisher implements pkg/outbox.Publisher. Each execution_outbox row
// publishes exactly one event to entry.StreamName; the typed payload depends on
// entry.EventType. Multi-effect operations are modelled as several rows written
// in one transaction at the call site, never as fan-out here.
type OutboxPublisher struct {
	redis  *goredis.Client
	logger *slog.Logger
}

var (
	_ outbox.Publisher = (*OutboxPublisher)(nil)
	_ outbox.Renderer  = (*OutboxPublisher)(nil)
)

// NewOutboxPublisher creates an OutboxPublisher wired to the given Redis client.
func NewOutboxPublisher(r *goredis.Client, l *slog.Logger) *OutboxPublisher {
	return &OutboxPublisher{redis: r, logger: l}
}

// Publish routes an outbox row to Redis: every event type XADDs a field map to
// entry.StreamName without a length cap (the dead-letter-controller's trim loop
// bounds every stream).
func (p *OutboxPublisher) Publish(ctx context.Context, entry *outbox.Entry) error {
	values, err := p.Render(entry)
	if err != nil {
		return err
	}
	args := p.xaddArgs(entry, values)
	if _, err := p.redis.XAdd(ctx, args).Result(); err != nil {
		return fmt.Errorf("xadd to %s: %w", entry.StreamName, pkgredis.MissingStreamError(args.Stream, err))
	}
	return nil
}

// xaddArgs builds the XADD for entry from its rendered fields. outbox_entry_id
// rides every XADD so consumer-side DedupWithOutboxEntryID catches a row
// republished with a fresh Redis message id. It sets no length cap.
//
// The stream is the prefixed key of entry.StreamName, and NOMKSTREAM keeps XADD
// from creating it: while the stream is missing the XADD fails and the outbox
// retries the row.
func (p *OutboxPublisher) xaddArgs(entry *outbox.Entry, values map[string]any) *goredis.XAddArgs {
	values["outbox_entry_id"] = entry.ID.String()
	return &goredis.XAddArgs{
		Stream:     pkgredis.Key(entry.StreamName),
		NoMkStream: true,
		Values:     values,
	}
}

// Render returns the field map Publish XADDs for entry, without
// outbox_entry_id. Every call returns a fresh map.
func (p *OutboxPublisher) Render(entry *outbox.Entry) (map[string]any, error) {
	values, err := p.toValues(entry)
	if err != nil {
		return nil, err
	}
	delete(values, "outbox_entry_id")
	return values, nil
}

// toValues routes entry.EventType to its typed struct and returns the field map
// for XADD. An unknown event type is a retryable error, not a dead-letter:
// during a rolling upgrade an older replica can dequeue a row a newer replica
// will publish once it cycles back.
func (p *OutboxPublisher) toValues(entry *outbox.Entry) (map[string]interface{}, error) {
	if slices.Contains(validation.LegResultEventTypes(), entry.EventType) {
		return legResultValues(entry)
	}
	switch entry.EventType {
	case outbox.DeadLetterEventType:
		values, err := outbox.DeadLetterValues(entry)
		if err != nil {
			return nil, fmt.Errorf("%w: dead-letter values: %v", pkgevents.ErrPermanent, err)
		}
		return values, nil

	case event.EventTypeTaskStatusReport:
		// The row stores the report beside its tenant; the envelope names the
		// row as the event, the time it was written and the tenant.
		tenantID, payload, err := outbox.UnwrapTenant(entry.Payload)
		if err != nil {
			return nil, fmt.Errorf("%w: task_status_report: %w", pkgevents.ErrPermanent, err)
		}
		var r pkgevents.TaskStatusReport
		if err := json.Unmarshal(payload, &r); err != nil {
			return nil, fmt.Errorf("%w: unmarshal task_status_report: %v", pkgevents.ErrPermanent, err)
		}
		values, err := pkgevents.TaskStatusReportFields(entry.ID.String(), tenantID, producer, entry.CreatedAt, r)
		if err != nil {
			return nil, fmt.Errorf("%w: render task_status_report: %v", pkgevents.ErrPermanent, err)
		}
		return values, nil

	case event.EventTypeMaxJobSizeTold:
		tenantID, payload, err := outbox.UnwrapTenant(entry.Payload)
		if err != nil {
			return nil, fmt.Errorf("%w: max_job_size_told: %w", pkgevents.ErrPermanent, err)
		}
		var told pkgevents.MaxJobSizeTold
		if err := json.Unmarshal(payload, &told); err != nil {
			return nil, fmt.Errorf("%w: unmarshal max_job_size_told: %v", pkgevents.ErrPermanent, err)
		}
		values, err := pkgevents.MaxJobSizeToldFields(entry.ID.String(), tenantID, producer, entry.CreatedAt, told)
		if err != nil {
			return nil, fmt.Errorf("%w: render max_job_size_told: %v", pkgevents.ErrPermanent, err)
		}
		return values, nil

	default:
		return nil, fmt.Errorf("execution publisher: unknown event_type %q (retryable: a newer replica may handle it during a rolling upgrade)", entry.EventType)
	}
}

// legResultValues renders a release check leg's result row (one of
// validation.LegResultEventTypes): the row stores the leg's body beside the
// tenant of its deployments; the envelope names the row as the event, the
// time it was written and the tenant, and the body travels as the "payload"
// field.
func legResultValues(entry *outbox.Entry) (map[string]interface{}, error) {
	tenantID, body, err := outbox.UnwrapTenant(entry.Payload)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", pkgevents.ErrPermanent, entry.EventType, err)
	}
	values, err := pkgevents.ReleaseLegFields(entry.ID.String(), tenantID, producer, entry.CreatedAt, body)
	if err != nil {
		return nil, fmt.Errorf("%w: render %s: %v", pkgevents.ErrPermanent, entry.EventType, err)
	}
	return values, nil
}
