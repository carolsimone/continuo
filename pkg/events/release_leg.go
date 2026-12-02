package events

import (
	"encoding/json"
	"fmt"
	"time"
)

// ReleaseLegSchemaVersion is the schema_version of every entry a release check
// leg travels on: the requests release-controller sends (validation.requested:v1,
// seed.build.requested:v1 and compile.requested:v1) and the results
// execution-controller sends back (validation.result:v1, seed.build.completed:v1
// and compile.completed:v1).
const ReleaseLegSchemaVersion = 1

// ReleaseLegFields renders body, the JSON object of one release check leg entry,
// as its "payload" field beside an envelope. eventID is the id of the outbox row
// that carries the entry, and tenantID the tenant the leg runs for. A body that
// is not JSON is an error.
func ReleaseLegFields(eventID, tenantID, producer string, occurredAt time.Time, body []byte) (map[string]any, error) {
	if !json.Valid(body) {
		return nil, fmt.Errorf("release check leg body of event %s is not JSON", eventID)
	}
	env := Envelope{
		EventID:       eventID,
		TenantID:      tenantID,
		OccurredAt:    occurredAt,
		Producer:      producer,
		SchemaVersion: ReleaseLegSchemaVersion,
	}
	return env.Fields(json.RawMessage(body))
}

// DecodeReleaseLeg reads the envelope of one release check leg entry and returns
// it with the entry's JSON payload, which each leg's consumer reads in its own
// shape. Every error wraps ErrMalformedEnvelope: an unreadable envelope, another
// schema_version, an envelope that names no tenant, or a payload that is not
// JSON.
func DecodeReleaseLeg(fields map[string]string) (Envelope, []byte, error) {
	env, payload, err := ParseEnvelope(fields)
	if err != nil {
		return Envelope{}, nil, err
	}
	if env.SchemaVersion != ReleaseLegSchemaVersion {
		return Envelope{}, nil, fmt.Errorf("%w: schema_version %d", ErrMalformedEnvelope, env.SchemaVersion)
	}
	if env.TenantID == "" {
		return Envelope{}, nil, fmt.Errorf("%w: no tenant", ErrMalformedEnvelope)
	}
	if !json.Valid(payload) {
		return Envelope{}, nil, fmt.Errorf("%w: payload is not JSON", ErrMalformedEnvelope)
	}
	return env, payload, nil
}
