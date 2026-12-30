package publisher_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/carolsimone/continuo/execution-controller/adapters/publisher"
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/event"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/service/reports"
	"github.com/carolsimone/continuo/execution-controller/service/validation"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/outbox"
	pkgredis "github.com/carolsimone/continuo/pkg/redis"
	"github.com/carolsimone/continuo/pkg/streams"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRedis(t *testing.T) *goredis.Client {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	createContractStreams(t, client)
	return client
}

// createContractStreams creates every contract stream under its prefixed key, as
// the streams-init step does: a publisher never creates a stream itself.
func createContractStreams(t *testing.T, client *goredis.Client) {
	t.Helper()
	for stream := range streams.Groups {
		require.NoError(t, client.XGroupCreateMkStream(context.Background(), pkgredis.Key(stream), "test-group", "$").Err())
	}
}

func lastEntryFields(t *testing.T, r *goredis.Client, stream string) map[string]interface{} {
	t.Helper()
	res, err := r.XRange(context.Background(), pkgredis.Key(stream), "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, res, 1)
	return res[0].Values
}

// A report row is published as one task.status.updated:v1 entry: the
// envelope names the row, the payload is the report.
func TestPublisher_TaskStatusReport(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	r := newRedis(t)
	pub := publisher.NewOutboxPublisher(r, logger)

	payload, err := json.Marshal(pkgevents.TaskStatusReport{RunID: "s1", TaskID: "t1", Attempt: 1, Status: "running"})
	require.NoError(t, err)

	stored, err := outbox.WrapTenant("acme", payload)
	require.NoError(t, err)

	id := uuid.New()
	require.NoError(t, pub.Publish(context.Background(), &outbox.Entry{
		ID: id, EventType: event.EventTypeTaskStatusReport, StreamName: streams.TaskStatusUpdatedV1, Payload: stored,
		CreatedAt: time.Now(),
	}))

	v := lastEntryFields(t, r, streams.TaskStatusUpdatedV1)
	assert.Equal(t, id.String(), v["event_id"])
	assert.Equal(t, "acme", v["tenant_id"])
	assert.Equal(t, "execution-controller", v["producer"])
	assert.JSONEq(t, string(payload), v["payload"].(string))
	assert.Equal(t, id.String(), v["outbox_entry_id"])
}

// Each leg result row is published as one entry of its stream: the envelope
// names the row, the tenant the row stores and the time it was written, and
// the payload is the leg's body, which release-controller decodes.
func TestPublisher_LegResultsCarryTheStoredTenant(t *testing.T) {
	cases := []struct {
		eventType, stream string
		body              string
	}{
		{validation.EventTypeValidationCompleted, streams.ValidationResultV1, `{"kind":"complete","release_id":"rel_1","aggregate_status":"ok","candidate_schema":"_candidate_rel_1"}`},
		{validation.EventTypeValidationNodeResult, streams.ValidationResultV1, `{"kind":"node","release_id":"rel_1","stage":"validation","node_id":"model.a","status":"ok"}`},
		{validation.EventTypeSeedBuildCompleted, streams.SeedBuildCompletedV1, `{"release_id":"rel_1","status":"ok","per_node":[{"node_id":"seed.x","status":"ok"}]}`},
		// Regression: the compile leg's aggregate event must be publishable — a
		// missing switch case stranded releases in `compiling` (no compile.completed:v1).
		{validation.EventTypeCompileCompleted, streams.CompileCompletedV1, `{"release_id":"rel_1","status":"ok"}`},
		{validation.EventTypeTableCheckCompleted, streams.TableCheckCompletedV1, `{"release_id":"rel_1","status":"ok","per_node":[{"node_id":"finance","status":"ok","tables":[]}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.eventType, func(t *testing.T) {
			r := newRedis(t)
			pub := publisher.NewOutboxPublisher(r, slog.New(slog.NewTextHandler(os.Stderr, nil)))
			id := uuid.New()
			created := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
			require.NoError(t, pub.Publish(context.Background(), &outbox.Entry{
				ID: id, EventType: tc.eventType, StreamName: tc.stream, Payload: storedReport(t, "acme", []byte(tc.body)), CreatedAt: created,
			}))

			v := lastEntryFields(t, r, tc.stream)
			assert.Equal(t, id.String(), v["outbox_entry_id"])
			fields := map[string]string{}
			for k, val := range v {
				fields[k] = val.(string)
			}
			env, payload, err := pkgevents.DecodeReleaseLeg(fields)
			require.NoError(t, err)
			assert.Equal(t, pkgevents.Envelope{EventID: id.String(), TenantID: "acme", OccurredAt: created, Producer: "execution-controller", SchemaVersion: 1}, env)
			assert.JSONEq(t, tc.body, string(payload), "the leg's body is published as its payload")
		})
	}
}

// A leg result row that stores no tenant cannot be published under a guessed
// one: it is a permanent error.
func TestPublisher_ALegResultRowWithoutATenantIsPermanent(t *testing.T) {
	entry := &outbox.Entry{ID: uuid.New(), EventType: validation.EventTypeCompileCompleted, StreamName: streams.CompileCompletedV1,
		Payload: []byte(`{"release_id":"rel_1","status":"ok"}`)}

	_, err := publisher.NewOutboxPublisher(nil, nil).Render(entry)

	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.ErrorIs(t, err, outbox.ErrNoTenant)
}

func TestPublisher_UnknownEventType(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	r := newRedis(t)
	pub := publisher.NewOutboxPublisher(r, logger)

	err := pub.Publish(context.Background(), &outbox.Entry{
		ID: uuid.New(), EventType: "unknown_type", StreamName: "x:v1", Payload: []byte(`{}`),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown event_type")
}

// TestPublisher_UnknownEventType_IsTransient guards Fix #3: an unknown
// event_type must NOT be classified as pkgevents.ErrPermanent. During a
// rolling deployment an old replica can dequeue a row for an event_type only
// a newer replica knows about; that row must be retried through its budget,
// not dead-lettered on attempt #1.
func TestPublisher_UnknownEventType_IsTransient(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	r := newRedis(t)
	pub := publisher.NewOutboxPublisher(r, logger)

	err := pub.Publish(context.Background(), &outbox.Entry{
		ID: uuid.New(), EventType: "not_yet_known_type", StreamName: "x:v1", Payload: []byte(`{}`),
	})
	require.Error(t, err)
	assert.False(t, errors.Is(err, pkgevents.ErrPermanent),
		"unknown event_type must be transient (plain error), not ErrPermanent")
}

// TestPublisher_ContractAllHandledEventTypes is a regression guard that asserts
// every event_type this component's outbox rows carry — from the dispatcher, the
// observer, and every other emit site — does NOT return "unknown
// event_type". An emit site whose event_type has no matching case in the
// publisher switch strands its row unpublished with no visible error until an
// operator notices the missing downstream event. The event_type constants are
// the single source of truth shared by every producer.
func TestPublisher_ContractAllHandledEventTypes(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	// Minimal valid payloads for each event_type — just enough for the publisher's
	// json.Unmarshal to succeed. Verbatim-passthrough cases ("payload" field) use
	// any valid JSON object.
	cases := []struct {
		eventType  string
		streamName string
		payload    []byte
	}{
		{
			eventType:  event.EventTypeTaskStatusReport,
			streamName: streams.TaskStatusUpdatedV1,
			payload:    storedReport(t, "default", mustMarshal(t, pkgevents.TaskStatusReport{RunID: "s1", TaskID: "t1", Status: "succeeded"})),
		},
		{
			// Uses the shared constant — the single source of truth for this wire string.
			eventType:  validation.EventTypeValidationCompleted,
			streamName: streams.ValidationResultV1,
			payload:    storedReport(t, "default", []byte(`{"release_id":"rel1","aggregate_status":"ok"}`)),
		},
		{
			eventType:  validation.EventTypeSeedBuildCompleted,
			streamName: streams.SeedBuildCompletedV1,
			payload:    storedReport(t, "default", []byte(`{"release_id":"rel1","status":"ok"}`)),
		},
		{
			eventType:  validation.EventTypeCompileCompleted,
			streamName: streams.CompileCompletedV1,
			payload:    storedReport(t, "default", []byte(`{"release_id":"rel1","status":"ok"}`)),
		},
		{
			eventType:  validation.EventTypeValidationNodeResult,
			streamName: streams.ValidationResultV1,
			payload:    storedReport(t, "default", []byte(`{"release_id":"rel1","stage":"validation","node_id":"node.a","status":"ok"}`)),
		},
		{
			eventType:  event.EventTypeMaxJobSizeTold,
			streamName: streams.WorkerMaxJobSizeToldV1,
			payload:    storedReport(t, "default", []byte(`{"told_at":"2026-12-30T09:00:01Z","max_job_sizes":{"default":{"memory_bytes":8589934592}}}`)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.eventType, func(t *testing.T) {
			r := newRedis(t)
			pub := publisher.NewOutboxPublisher(r, logger)
			err := pub.Publish(context.Background(), &outbox.Entry{
				ID:         uuid.New(),
				EventType:  tc.eventType,
				StreamName: tc.streamName,
				Payload:    tc.payload,
			})
			// The only acceptable error here is an infrastructure error (e.g. Redis
			// down); "unknown event_type" is never acceptable.
			if err != nil {
				assert.NotContains(t, err.Error(), "unknown event_type",
					"event_type %q must be handled by the publisher switch", tc.eventType)
			}
		})
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

// TestPublisher_BadPayloadReturnsError verifies a malformed payload for a known
// event_type surfaces the unmarshal error rather than silently swallowing it.
func TestPublisher_BadPayloadReturnsError(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	r := newRedis(t)
	pub := publisher.NewOutboxPublisher(r, logger)

	err := pub.Publish(context.Background(), &outbox.Entry{
		ID: uuid.New(), EventType: event.EventTypeTaskStatusReport, Payload: storedReport(t, "default", []byte(`"not a report"`)), StreamName: "x:v1",
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unmarshal task_status_report")
}

// TestPublisher_NodeUpdatedRowIsUnknown pins that execution-controller
// publishes nothing to node.updated:v1: a node_updated row left in
// execution_outbox is retried as an unknown event_type and dead-lettered when
// its budget is spent, never written to the retired stream.
func TestPublisher_NodeUpdatedRowIsUnknown(t *testing.T) {
	pub := publisher.NewOutboxPublisher(newRedis(t), slog.New(slog.NewTextHandler(os.Stderr, nil)))
	err := pub.Publish(context.Background(), &outbox.Entry{
		ID: uuid.New(), EventType: "node_updated", StreamName: "node.updated:v1",
		Payload: []byte(`{"task_id":"t1","run_id":"s1","status":"FAILED"}`),
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown event_type")
	assert.False(t, errors.Is(err, pkgevents.ErrPermanent), "an unknown event_type is retried, not dead-lettered at once")
}

// recordedOutbox keeps every outbox entry written.
type recordedOutbox struct {
	outbox.Repository
	created []*outbox.Entry
}

func (r *recordedOutbox) Create(_ context.Context, e *outbox.Entry) error {
	r.created = append(r.created, e)
	return nil
}

// A report of every status, stopped included, is published under the tenant of
// the deployment it was written for: the report writer stores the tenant with
// the row and the renderer puts it on the envelope.
func TestReport_CarriesTheDeploymentsTenant(t *testing.T) {
	for _, status := range []pkgmodel.AttemptStatus{
		pkgmodel.AttemptStatusQueued, pkgmodel.AttemptStatusRunning, pkgmodel.AttemptStatusSucceeded,
		pkgmodel.AttemptStatusFailed, pkgmodel.AttemptStatusStopped,
	} {
		t.Run(string(status), func(t *testing.T) {
			cmd := command.DeployTask{TenantID: "acme", TaskID: uuid.NewString(), RunID: uuid.NewString(), Attempt: 1,
				JobName: "svc-sch-tbl-7f3e1a2b-r1"}
			d := model.NewDeployment(cmd, nil, time.Now())
			message := ""
			if status == pkgmodel.AttemptStatusFailed {
				d.Observe(model.AttemptFacts{Reason: pkgmodel.FailureReasonExitCode, Message: "past its deadline"})
				message = "past its deadline"
			}
			out := &recordedOutbox{}
			require.NoError(t, reports.Write(context.Background(), out, d, status, message))
			require.Len(t, out.created, 1)
			entry := out.created[0]
			entry.ID, entry.CreatedAt = uuid.New(), time.Now()

			values, err := publisher.NewOutboxPublisher(nil, nil).Render(entry)

			require.NoError(t, err)
			assert.Equal(t, "acme", values["tenant_id"])
			assert.Contains(t, values["payload"], cmd.TaskID, "the envelope's payload is the report itself")
		})
	}
}

// A report row that stores no tenant cannot be published under a guessed one:
// it is a permanent error.
func TestPublisher_AReportRowWithoutATenantIsPermanent(t *testing.T) {
	entry := &outbox.Entry{ID: uuid.New(), EventType: event.EventTypeTaskStatusReport, StreamName: streams.TaskStatusUpdatedV1,
		Payload: mustMarshal(t, pkgevents.TaskStatusReport{RunID: "s1", TaskID: "t1", Status: "running"})}

	_, err := publisher.NewOutboxPublisher(nil, nil).Render(entry)

	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.ErrorIs(t, err, outbox.ErrNoTenant)
}

// storedReport is the payload of a report or leg result row of tenantID: the
// event stored beside its tenant.
func storedReport(t *testing.T, tenantID string, report []byte) []byte {
	t.Helper()
	stored, err := outbox.WrapTenant(tenantID, report)
	require.NoError(t, err)
	return stored
}
