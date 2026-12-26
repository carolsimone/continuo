package k8sjobs

import (
	"encoding/json"
	"time"

	"github.com/carolsimone/continuo/worker/domain/protocol"
)

// annotationTaskAttempt names, on the Job of a task's attempt, which attempt it is
// and its two moments only run-controller stamps, so a restarted worker exports the
// attempt's node telemetry as the one that created the Job would have. A Job the
// worker adopted has none.
const annotationTaskAttempt = "continuo-worker/task-attempt"

// taskAttemptJSON is the JSON form of that note.
type taskAttemptJSON struct {
	Tenant       string    `json:"tenant"`
	Project      string    `json:"project"`
	Schema       string    `json:"schema"`
	Table        string    `json:"table"`
	Schedule     string    `json:"schedule"`
	Run          string    `json:"run"`
	Task         string    `json:"task"`
	Number       int32     `json:"number"`
	Release      string    `json:"release"`
	TaskReadyAt  time.Time `json:"task_ready_at,omitzero"`
	DispatchedAt time.Time `json:"dispatched_at,omitzero"`
}

func encodeTaskAttempt(a protocol.TaskAttempt) string {
	// A taskAttemptJSON always marshals.
	raw, _ := json.Marshal(taskAttemptJSON(a))
	return string(raw)
}

// decodeTaskAttempt reads the note, nil when there is none or it does not parse.
func decodeTaskAttempt(raw string) *protocol.TaskAttempt {
	var note taskAttemptJSON
	if raw == "" || json.Unmarshal([]byte(raw), &note) != nil {
		return nil
	}
	return new(protocol.TaskAttempt(note))
}
