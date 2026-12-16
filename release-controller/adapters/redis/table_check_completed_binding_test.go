package redis

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/carolsimone/continuo/release-controller/service/handlers"
)

// A table.check.completed:v1 payload maps to the handler's input: each
// project's Job outcome, log, attempt, duration and message, and its answer
// per table.
func TestTableCheckResultDTO_MapsToTheHandlersInput(t *testing.T) {
	payload := `{
		"release_id": "rel-1",
		"status": "failed",
		"error_detail": "",
		"recipe_refused": false,
		"per_node": [
			{"node_id": "finance", "status": "ok", "dbt_log_uri": "s3://logs/finance.log", "attempt_id": "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", "duration_ms": 6400,
			 "tables": [{"schema": "finance", "name": "table_a", "present": true}, {"schema": "finance", "name": "table_b", "present": false}]},
			{"node_id": "other", "status": "failed", "error_detail": "warehouse_unreachable: connection refused", "tables": []}
		]
	}`
	var dto tableCheckResultDTO
	require.NoError(t, json.Unmarshal([]byte(payload), &dto))

	assert.Equal(t, handlers.HandleTableCheckResultInput{
		ReleaseID: "rel-1",
		Status:    "failed",
		Projects: []handlers.ProjectTableCheck{
			{Project: "finance", Status: "ok", DBTLogURI: "s3://logs/finance.log", AttemptID: "8b0e6f7c-2f3a-4d6e-9b1a-0c5d7e3f4a21", DurationMS: 6400, Tables: []handlers.TableAnswer{
				{Schema: "finance", Name: "table_a", Present: true}, {Schema: "finance", Name: "table_b", Present: false},
			}},
			{Project: "other", Status: "failed", ErrorDetail: "warehouse_unreachable: connection refused", Tables: []handlers.TableAnswer{}},
		},
	}, dto.toInput())
}
