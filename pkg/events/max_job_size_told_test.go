package events_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
)

const maxJobSizesJSON = `{"default":{"memory_bytes":8589934592,"cpu_millicores":4000},"projects":{"ml":{"memory_bytes":68719476736},"sales":{"cpu_millicores":500}}}`

func someMaxJobSizes() model.MaxJobSizes {
	return model.MaxJobSizes{
		Default: model.JobAmounts{MemoryBytes: 8 << 30, CPUMillicores: 4000},
		Projects: map[string]model.JobAmounts{
			"sales": {CPUMillicores: 500},
			"ml":    {MemoryBytes: 64 << 30},
		},
	}
}

func TestMaxJobSizeTold_GoldenEntryRoundTrips(t *testing.T) {
	told := time.Date(2026, 12, 30, 10, 0, 1, 250_000_000, time.FixedZone("CET", 3600))
	fields, err := events.MaxJobSizeToldFields("ev-1", "acme", "execution-controller", told, events.MaxJobSizeTold{ToldAt: told, MaxJobSizes: someMaxJobSizes()})
	require.NoError(t, err)
	assert.JSONEq(t, `{"told_at":"2026-12-30T09:00:01.25Z","max_job_sizes":`+maxJobSizesJSON+`}`, fields["payload"].(string))

	env, got, err := events.DecodeMaxJobSizeTold(stringFields(fields))
	require.NoError(t, err)
	assert.Equal(t, "acme", env.TenantID)
	assert.True(t, told.Equal(got.ToldAt))
	assert.Equal(t, someMaxJobSizes(), got.MaxJobSizes)
}

func TestDecodeMaxJobSizeTold_RefusesAnEntryThatCannotBeApplied(t *testing.T) {
	entry := func(tenant, version, payload string) map[string]string {
		return map[string]string{"event_id": "ev-1", "tenant_id": tenant, "occurred_at": "2026-12-30T09:00:01.250000Z",
			"producer": "execution-controller", "schema_version": version, "payload": payload}
	}
	good := `{"told_at":"2026-12-30T09:00:01Z","max_job_sizes":` + maxJobSizesJSON + `}`
	_, _, err := events.DecodeMaxJobSizeTold(entry("acme", "1", good))
	require.NoError(t, err)

	for name, fields := range map[string]map[string]string{
		"another schema version": entry("acme", "2", good),
		"no tenant":              entry("", "1", good),
		"a payload of no JSON":   entry("acme", "1", "told"),
		"no time":                entry("acme", "1", `{"max_job_sizes":`+maxJobSizesJSON+`}`),
		"no sizes":               entry("acme", "1", `{"told_at":"2026-12-30T09:00:01Z"}`),
		"a size below 0":         entry("acme", "1", `{"told_at":"2026-12-30T09:00:01Z","max_job_sizes":{"default":{"memory_bytes":-1}}}`),
		"a project's size below 0": entry("acme", "1",
			`{"told_at":"2026-12-30T09:00:01Z","max_job_sizes":{"default":{},"projects":{"ml":{"cpu_millicores":-1}}}}`),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := events.DecodeMaxJobSizeTold(fields)
			assert.ErrorIs(t, err, events.ErrMalformedEnvelope)
		})
	}
}

func TestMaxJobSizesJSON_RoundTrips(t *testing.T) {
	raw := events.EncodeMaxJobSizes(someMaxJobSizes())
	assert.JSONEq(t, maxJobSizesJSON, string(raw))
	got, err := events.DecodeMaxJobSizes(raw)
	require.NoError(t, err)
	assert.Equal(t, someMaxJobSizes(), got)

	raw = events.EncodeMaxJobSizes(model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 1}})
	assert.JSONEq(t, `{"default":{"memory_bytes":1}}`, string(raw))
	got, err = events.DecodeMaxJobSizes(raw)
	require.NoError(t, err)
	assert.Equal(t, model.MaxJobSizes{Default: model.JobAmounts{MemoryBytes: 1}}, got)

	_, err = events.DecodeMaxJobSizes([]byte(`null`))
	assert.Error(t, err)
}
