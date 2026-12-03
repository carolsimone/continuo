package events_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/events"
)

// A release check leg entry carries the leg's JSON body as its payload beside an
// envelope that names the tenant the leg runs for.
func TestReleaseLeg_RoundTripsTheTenantAndTheBody(t *testing.T) {
	occurred := time.Date(2026, 12, 2, 9, 30, 0, 123456000, time.UTC)
	body := []byte(`{"release_id":"rel-1","project":"shop","image_tag":"v1","bucket":"b"}`)

	fields, err := events.ReleaseLegFields("row-1", "acme", "release-controller", occurred, body)
	require.NoError(t, err)

	env, payload, err := events.DecodeReleaseLeg(stringFields(fields))
	require.NoError(t, err)
	assert.JSONEq(t, string(body), string(payload))
	assert.Equal(t, events.Envelope{
		EventID: "row-1", TenantID: "acme", OccurredAt: occurred, Producer: "release-controller", SchemaVersion: 1,
	}, env)
}

func TestDecodeReleaseLeg_RefusesAnEntryThatNamesNoTenantOrHasNoEnvelope(t *testing.T) {
	valid := func(t *testing.T) map[string]string {
		t.Helper()
		fields, err := events.ReleaseLegFields("row-1", "acme", "release-controller", time.Unix(0, 0), []byte(`{"release_id":"rel-1"}`))
		require.NoError(t, err)
		return stringFields(fields)
	}
	cases := map[string]func(f map[string]string) map[string]string{
		"no tenant":          func(f map[string]string) map[string]string { f["tenant_id"] = ""; return f },
		"another version":    func(f map[string]string) map[string]string { f["schema_version"] = "2"; return f },
		"no payload":         func(f map[string]string) map[string]string { delete(f, "payload"); return f },
		"a payload alone":    func(f map[string]string) map[string]string { return map[string]string{"payload": f["payload"]} },
		"a payload not JSON": func(f map[string]string) map[string]string { f["payload"] = "{"; return f },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := events.DecodeReleaseLeg(mutate(valid(t)))
			require.ErrorIs(t, err, events.ErrMalformedEnvelope)
		})
	}
}

func TestReleaseLegFields_RefusesABodyThatIsNotJSON(t *testing.T) {
	_, err := events.ReleaseLegFields("row-1", "acme", "release-controller", time.Unix(0, 0), []byte(`{`))
	require.Error(t, err)
}
