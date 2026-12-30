package redis

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/carolsimone/continuo/pkg/warehouse"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fixtureDispatch reads the golden task.dispatch:v1 entry as XREADGROUP
// returns it: every field a string, the payload as JSON text.
func fixtureDispatch(t *testing.T) goredis.XMessage {
	t.Helper()
	return goldenDispatch(t, "task_dispatch_v1.json")
}

// goldenDispatch reads the golden task.dispatch:v1 entry of pkg/events'
// testdata file name as XREADGROUP returns it.
func goldenDispatch(t *testing.T, name string) goredis.XMessage {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "pkg", "events", "testdata", name)) //nolint:gosec // G304: name is one of the fixed golden file names
	require.NoError(t, err)
	var fx struct {
		Fields map[string]json.RawMessage `json:"fields"`
	}
	require.NoError(t, json.Unmarshal(raw, &fx))
	values := map[string]any{}
	for k, v := range fx.Fields {
		if k == "payload" {
			values[k] = string(v)
			continue
		}
		var s string
		require.NoError(t, json.Unmarshal(v, &s))
		values[k] = s
	}
	return goredis.XMessage{ID: "1-0", Values: values}
}

func TestParseTaskDispatch_ReadsTheGoldenEntry(t *testing.T) {
	evt, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Equal(t, "default", evt.TenantID)
	assert.Equal(t, uuid.MustParse("7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b"), evt.RunID)
	assert.Equal(t, uuid.MustParse("3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a"), evt.TaskID)
	assert.Equal(t, 1, evt.Attempt)
	assert.Equal(t, pkgmodel.AttemptStatusDispatched, evt.KnownStatus)
	assert.Equal(t, "service-1-e2e-schema-ftable-e-7f3e1a2b-r1", evt.JobName)
	assert.Equal(t, int64(86400), evt.TimeoutSeconds)
	assert.Equal(t, "dbt-model", evt.NodeType)
}

// An entry whose attempt cannot be read is dead-lettered.
// A dispatch of a node whose release named its image's digest reaches the
// deploy command with it, and the command's Job spec carries it.
func TestParseTaskDispatch_ReadsTheImageDigest(t *testing.T) {
	evt, err := ParseTaskDispatch(goldenDispatch(t, "task_dispatch_v1_image_digest.json"))
	require.NoError(t, err)
	const digest = "sha256:6553655365536553655365536553655365536553655365536553655365536553"
	assert.Equal(t, digest, evt.ImageDigest)
	assert.Equal(t, digest, evt.Command().ImageDigest)
	assert.Equal(t, digest, evt.Command().ToJobSpec().ImageDigest)

	plain, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Empty(t, plain.Command().ImageDigest)
}

func TestParseTaskDispatch_AnEntryWithoutItsAttemptIsPermanent(t *testing.T) {
	msg := fixtureDispatch(t)
	msg.Values["payload"] = `{"run_id":"7f3e1a2b-4c5d-4e6f-8a9b-0c1d2e3f4a5b","task_id":"3e8d7c6b-5a49-4382-9170-6f5e4d3c2b1a"}`

	_, err := ParseTaskDispatch(msg)

	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}

// An entry that names no tenant is dead-lettered: its attempt's reports could
// not be published under one.
func TestParseTaskDispatch_AnEntryWithoutATenantIsPermanent(t *testing.T) {
	msg := fixtureDispatch(t)
	msg.Values["tenant_id"] = ""

	_, err := ParseTaskDispatch(msg)

	require.ErrorIs(t, err, pkgevents.ErrPermanent)
}

func TestParseTaskDispatch_ReadsContentHash(t *testing.T) {
	msg := fixtureDispatch(t)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(msg.Values["payload"].(string)), &payload))
	payload["content_hash"] = "sha256:91d4c0"
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	msg.Values["payload"] = string(raw)
	evt, err := ParseTaskDispatch(msg)
	require.NoError(t, err)
	assert.Equal(t, "sha256:91d4c0", evt.ContentHash)
}

func TestParseTaskDispatch_ReadsTheDependentsCheck(t *testing.T) {
	evt, err := ParseTaskDispatch(goldenDispatch(t, "task_dispatch_v1_dependents_check.json"))
	require.NoError(t, err)
	assert.Equal(t, &seedreload.DependentsCheck{Mode: seedreload.CheckMode, Family: warehouse.SchemaBound,
		Relation: "analytics.seed_fx_rates_eur", Allowed: []string{"analytics.fx_rates_current", "analytics.fx_rates_latest_eur"},
		Acknowledged: []string{}}, evt.DependentsCheck)
	assert.Equal(t, "dbt-seed", evt.NodeType)
	assert.Equal(t, uuid.MustParse("a1c3e5f7-2b4d-4f60-8a1c-3e5f7b9d1a2c"), evt.TaskID)

	plain, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Nil(t, plain.DependentsCheck)
}

func TestParseTaskDispatch_ReadsTheOverrideOfTheFullRefreshSetting(t *testing.T) {
	evt, err := ParseTaskDispatch(goldenDispatch(t, "task_dispatch_v1_overrides_full_refresh_setting.json"))
	require.NoError(t, err)
	assert.True(t, evt.OverridesFullRefreshSetting)
	assert.True(t, evt.Command().OverridesFullRefreshSetting)

	plain, err := ParseTaskDispatch(goldenDispatch(t, "task_dispatch_v1_dependents_check.json"))
	require.NoError(t, err)
	assert.False(t, plain.OverridesFullRefreshSetting)
}

// The release and the two moments run-controller stamps reach the attempt's
// command; a dispatch of an older run-controller, which tells none, is taken
// without them.
func TestParseTaskDispatch_ReadsTheReleaseAndTheTwoMoments(t *testing.T) {
	evt, err := ParseTaskDispatch(goldenDispatch(t, "task_dispatch_v1_node_telemetry.json"))
	require.NoError(t, err)
	cmd := evt.Command()
	ready, dispatched := time.Date(2026, 10, 20, 23, 1, 49, 871204000, time.UTC), time.Date(2026, 10, 20, 23, 1, 52, 398000, time.UTC)
	assert.Equal(t, "rel-9f2c4e71", cmd.ReleaseID)
	assert.Equal(t, &ready, cmd.TaskReadyAt)
	assert.Equal(t, &dispatched, cmd.DispatchedAt)

	older, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Empty(t, older.Command().ReleaseID)
	assert.Nil(t, older.Command().TaskReadyAt)
	assert.Nil(t, older.Command().DispatchedAt)
}

// The memory and the CPU the node's contract asks for reach the attempt's
// command and its Job spec; a dispatch that names neither asks for none.
func TestParseTaskDispatch_ReadsTheSizeTheNodeAsksFor(t *testing.T) {
	msg := fixtureDispatch(t)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(msg.Values["payload"].(string)), &payload))
	payload["memory_bytes"], payload["cpu_millicores"] = 8589934592, 2500
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	msg.Values["payload"] = string(raw)

	evt, err := ParseTaskDispatch(msg)
	require.NoError(t, err)
	asked := pkgmodel.JobAmounts{MemoryBytes: 8589934592, CPUMillicores: 2500}
	assert.Equal(t, asked, evt.Command().Asked)
	assert.Equal(t, asked, evt.Command().ToJobSpec().Asked)

	plain, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Zero(t, plain.Command().Asked)
}

// How many of the task's attempts were killed for their memory before this one
// reaches the attempt's command and its Job spec; a dispatch that names none,
// as every first attempt's, reads as none.
func TestParseTaskDispatch_ReadsTheMemoryKillsBeforeTheAttempt(t *testing.T) {
	msg := fixtureDispatch(t)
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(msg.Values["payload"].(string)), &payload))
	payload["memory_kills"] = 2
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	msg.Values["payload"] = string(raw)

	evt, err := ParseTaskDispatch(msg)
	require.NoError(t, err)
	assert.Equal(t, int32(2), evt.Command().MemoryKills)
	assert.Equal(t, int32(2), evt.Command().ToJobSpec().MemoryKills)

	plain, err := ParseTaskDispatch(fixtureDispatch(t))
	require.NoError(t, err)
	assert.Zero(t, plain.Command().MemoryKills)
}
