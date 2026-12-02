package redis

import (
	"encoding/json"
	"testing"
	"time"

	pkgevents "github.com/carolsimone/continuo/pkg/events"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// legTenant is the tenant the leg request test messages name.
const legTenant = "acme"

// legRequestMsg builds a leg request entry as release-controller's relay writes
// it: the JSON body as the "payload" field beside an envelope naming tenantID,
// plus outbox_entry_id when one is given.
func legRequestMsg(t *testing.T, id, tenantID string, body []byte, outboxEntryID string) goredis.XMessage {
	t.Helper()
	fields, err := pkgevents.ReleaseLegFields("event-"+id, tenantID, "release-controller", time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC), body)
	require.NoError(t, err)
	values := make(map[string]any, len(fields)+1)
	for k, v := range fields {
		values[k] = v
	}
	if outboxEntryID != "" {
		values["outbox_entry_id"] = outboxEntryID
	}
	return goredis.XMessage{ID: id, Values: values}
}

// legRequestParsers runs each leg request parser over a message and returns the
// tenant it read.
var legRequestParsers = map[string]struct {
	body  func() map[string]any
	parse func(goredis.XMessage) (string, error)
}{
	"compile.requested": {compileRequestedPayload, func(m goredis.XMessage) (string, error) {
		e, err := ParseCompileRequested(m)
		return e.TenantID, err
	}},
	"seed.build.requested": {seedBuildPayload, func(m goredis.XMessage) (string, error) {
		e, err := ParseSeedBuildRequested(m)
		return e.TenantID, err
	}},
	"validation.requested": {validationPayload, func(m goredis.XMessage) (string, error) {
		e, err := ParseValidationRequested(m)
		return e.TenantID, err
	}},
}

// A leg request names in its envelope the tenant the leg runs for, and the
// parsed request carries it.
func TestParseLegRequest_ReadsTheTenantFromTheEnvelope(t *testing.T) {
	for name, p := range legRequestParsers {
		t.Run(name, func(t *testing.T) {
			body, err := json.Marshal(p.body())
			require.NoError(t, err)
			tenantID, err := p.parse(legRequestMsg(t, "1-0", "globex", body, ""))
			require.NoError(t, err)
			assert.Equal(t, "globex", tenantID)
		})
	}
}

// A leg request whose envelope names no tenant, or that has no envelope, cannot
// say whose leg it is: it is refused, never run under a tenant of
// execution-controller's choosing.
func TestParseLegRequest_RefusesARequestThatNamesNoTenant(t *testing.T) {
	for name, p := range legRequestParsers {
		t.Run(name, func(t *testing.T) {
			body, err := json.Marshal(p.body())
			require.NoError(t, err)

			_, err = p.parse(legRequestMsg(t, "1-0", "", body, ""))
			require.Error(t, err, "an envelope that names no tenant")

			_, err = p.parse(goredis.XMessage{ID: "1-0", Values: map[string]any{"payload": string(body)}})
			require.Error(t, err, "a payload with no envelope")
		})
	}
}
