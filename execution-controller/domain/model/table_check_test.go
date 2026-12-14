package model

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The table check Job's block is its project's answer, table by table; a
// block that is no tables_exist block, or that lists no table, is no answer.
func TestReadTableAnswers(t *testing.T) {
	block := `{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"finance","op":"tables_exist","tables":[{"schema":"finance","name":"table_a","present":true},{"schema":"finance","name":"table_b","present":false}]}`
	assert.Equal(t, []TableAnswer{{Schema: "finance", Name: "table_a", Present: true}, {Schema: "finance", Name: "table_b", Present: false}},
		ReadTableAnswers(block))
	assert.Nil(t, ReadTableAnswers(""))
	assert.Nil(t, ReadTableAnswers(`{"schema_version":1,"status":"success","message":"","failures":0,"unique_id":"x","op":"dependents_check"}`))
	assert.Nil(t, ReadTableAnswers(`{"schema_version":1,"status":"error","message":"warehouse_unreachable: refused","failures":1,"unique_id":"finance","op":"tables_exist","tables":[]}`))
}

// The answer a table check Job printed is kept once seen, as the other facts
// an observation adds are.
func TestAttemptFacts_MergeKeepsTheFirstTableAnswer(t *testing.T) {
	first := []TableAnswer{{Schema: "finance", Name: "table_a", Present: true}}
	merged, changed := AttemptFacts{}.Merge(AttemptFacts{Tables: first})
	assert.True(t, changed)
	assert.Equal(t, first, merged.Tables)
	again, changed := merged.Merge(AttemptFacts{Tables: []TableAnswer{{Schema: "finance", Name: "table_a"}}})
	assert.False(t, changed)
	assert.Equal(t, first, again.Tables)
}
