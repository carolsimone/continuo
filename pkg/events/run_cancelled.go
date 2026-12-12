package events

import "time"

// RunCancelledSchemaVersion is the schema_version of run.cancelled:v1 entries.
const RunCancelledSchemaVersion = 1

// RunCancelled is the payload of a run.cancelled:v1 entry: run-controller cancelled
// the run, and every attempt of it that was dispatched and has not ended must
// be stopped. CancelledBy and Reason are the operator's own words and only
// displayed. Attempts lists each attempt to stop with the name of its Job and
// its timeout; it is an empty array when none was in flight.
type RunCancelled struct {
	RunID       string             `json:"run_id"`
	CancelledBy string             `json:"cancelled_by"`
	Reason      string             `json:"reason"`
	Attempts    []CancelledAttempt `json:"attempts"`
}

// CancelledAttempt names one attempt of a cancelled run, the Job that runs
// it, and TimeoutSeconds, how long the attempt's container may run, the
// timeout its dispatch carries (task.dispatch:v1 timeout_seconds), from which
// execution-controller tells when no pod of an attempt it holds no record of
// can still run. TimeoutSeconds is 0, and left out, when the producer sends
// none.
type CancelledAttempt struct {
	TaskID         string `json:"task_id"`
	Attempt        int32  `json:"attempt"`
	JobName        string `json:"job_name"`
	TimeoutSeconds int64  `json:"timeout_seconds,omitempty"`
}

// RunCancelledFields renders p as the Redis fields of one run.cancelled:v1
// entry. eventID is the id of the outbox row that carries the entry.
func RunCancelledFields(eventID, tenantID, producer string, occurredAt time.Time, p RunCancelled) (map[string]any, error) {
	if p.Attempts == nil {
		p.Attempts = []CancelledAttempt{}
	}
	env := Envelope{
		EventID:       eventID,
		TenantID:      tenantID,
		OccurredAt:    occurredAt,
		Producer:      producer,
		SchemaVersion: RunCancelledSchemaVersion,
	}
	return env.Fields(p)
}
