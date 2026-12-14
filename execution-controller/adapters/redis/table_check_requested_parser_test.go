package redis

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/execution-controller/domain/events"
)

func tableCheckRequestedBody(t *testing.T, payload map[string]any) []byte {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	return body
}

func validTableCheckRequested() map[string]any {
	return map[string]any{
		"release_id": "rel-tc-1",
		"project":    "core",
		"fix":        true,
		"projects": []map[string]any{
			{"project_name": "finance", "tables": []map[string]any{
				{"unique_id": "finance.table_a", "schema_name": "finance", "table_name": "table_a"},
				{"unique_id": "finance.table_b", "schema_name": "finance", "table_name": "table_b"},
			}},
			{"project_name": "other", "tables": []map[string]any{
				{"unique_id": "other.table_xx", "schema_name": "other", "table_name": "table_xx"},
			}},
		},
	}
}

// A table check request names, per project, the tables its login is asked
// about, each as "<schema>.<table>".
func TestParseTableCheckRequested_HappyPath(t *testing.T) {
	outboxEntryID := uuid.New()
	msg := legRequestMsg(t, "6-0", legTenant, tableCheckRequestedBody(t, validTableCheckRequested()), outboxEntryID.String())

	evt, err := ParseTableCheckRequested(msg)
	require.NoError(t, err)

	assert.Equal(t, events.TableCheckRequested{
		TenantID: legTenant, OutboxEntryID: outboxEntryID, ReleaseID: "rel-tc-1", Project: "core", Fix: true,
		Projects: []events.TableCheckProject{
			{Project: "finance", Tables: []string{"finance.table_a", "finance.table_b"}},
			{Project: "other", Tables: []string{"other.table_xx"}},
		},
	}, evt)
}

// A request that cannot be run is refused: no release, no project to ask, a
// project that asks about nothing, or a table that names no schema.
func TestParseTableCheckRequested_RefusesARequestItCannotRun(t *testing.T) {
	cases := map[string]func(map[string]any){
		"no release_id": func(p map[string]any) { delete(p, "release_id") },
		"no projects":   func(p map[string]any) { p["projects"] = []map[string]any{} },
		"a project with no name": func(p map[string]any) {
			p["projects"] = []map[string]any{{"project_name": "", "tables": []map[string]any{{"schema_name": "s", "table_name": "t"}}}}
		},
		"a project with no table": func(p map[string]any) {
			p["projects"] = []map[string]any{{"project_name": "finance", "tables": []map[string]any{}}}
		},
		"a table with no schema": func(p map[string]any) {
			p["projects"] = []map[string]any{{"project_name": "finance", "tables": []map[string]any{{"schema_name": "", "table_name": "t"}}}}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			p := validTableCheckRequested()
			change(p)
			_, err := ParseTableCheckRequested(legRequestMsg(t, "7-0", legTenant, tableCheckRequestedBody(t, p), ""))
			assert.Error(t, err)
		})
	}
}
