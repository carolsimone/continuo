package events

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// TaskStatusReportSchemaVersion is the schema_version of
// task.status.updated:v1 entries.
const TaskStatusReportSchemaVersion = 1

// TaskStatusReport is the payload of a task.status.updated:v1 entry: what
// execution-controller knows of one attempt. A report is cumulative: it
// carries every fact known of the attempt so far, so a final report holds the
// queue and start times even when the reports before it were lost. Status is
// a value of the attempt_status vocabulary: queued (execution-controller
// accepted the attempt), running (its main container started), succeeded,
// stopped (its run was cancelled and no pod of it can run again) or failed; a
// failed report names its FailureReason and the FailureClass that
// reason is filed under. JobCreatedAt is when the attempt's Job was created and
// PodHasMachineAt when its pod got its machine; PodName and MachineName name
// the two. MemoryLimitBytes is the memory limit of the attempt's main container.
// MainContainerStartedAt is when the attempt's main container started,
// CodeStartedAt when the node's code did, and RuntimeExitedAt when the node's
// runtime exited. Each of these is absent until the worker has told it.
//
// The times come from several clocks. People read them, as an attempt's stages or
// a node's usual duration, and nothing is decided by comparing two of them:
// QueuedAt is execution-controller's clock, StartedAt and FinishedAt are the times
// the kubelet of the machine the pod ran on wrote, in whole seconds, and the
// others are the worker's, turned into continuo's server time by the worker.
type TaskStatusReport struct {
	RunID                  string              `json:"run_id"`
	TaskID                 string              `json:"task_id"`
	Attempt                int32               `json:"attempt"`
	JobName                string              `json:"job_name"`
	Status                 model.AttemptStatus `json:"status"`
	QueuedAt               *time.Time          `json:"queued_at,omitempty"`
	JobCreatedAt           *time.Time          `json:"job_created_at,omitempty"`
	PodHasMachineAt        *time.Time          `json:"pod_has_machine_at,omitempty"`
	PodName                string              `json:"pod_name,omitempty"`
	MachineName            string              `json:"machine_name,omitempty"`
	MemoryLimitBytes       int64               `json:"memory_limit_bytes,omitempty"`
	MainContainerStartedAt *time.Time          `json:"main_container_started_at,omitempty"`
	CodeStartedAt          *time.Time          `json:"code_started_at,omitempty"`
	RuntimeExitedAt        *time.Time          `json:"runtime_exited_at,omitempty"`
	StartedAt              *time.Time          `json:"started_at,omitempty"`
	FinishedAt             *time.Time          `json:"finished_at,omitempty"`
	ExecutionSeconds       *float64            `json:"execution_seconds,omitempty"`
	ExitCode               *int32              `json:"exit_code,omitempty"`
	FailureClass           string              `json:"failure_class,omitempty"`
	FailureReason          string              `json:"failure_reason,omitempty"`
	ErrorMessage           string              `json:"error_message,omitempty"`
	LogS3Key               string              `json:"log_s3_key,omitempty"`
	RunResultsURI          string              `json:"run_results_uri,omitempty"`
	ParseCache             string              `json:"parse_cache,omitempty"`
	ParseCacheReason       string              `json:"parse_cache_reason,omitempty"`
	// DependentsCheck is what the dependents check found in the warehouse. Absent
	// on a report of an attempt that ran no dependents check.
	DependentsCheck *DependentsCheckFindings `json:"dependents_check,omitempty"`
	// NodeTelemetry is what the rest of the attempt's node telemetry adds up to.
	// Only the report of an attempt that ended has it.
	NodeTelemetry *NodeTelemetry `json:"node_telemetry,omitempty"`
}

// TaskStatusReportFields renders p as the Redis fields of one
// task.status.updated:v1 entry, its times in UTC. eventID is the id of the
// outbox row that carries the entry.
func TaskStatusReportFields(eventID, tenantID, producer string, occurredAt time.Time, p TaskStatusReport) (map[string]any, error) {
	for _, at := range []**time.Time{&p.QueuedAt, &p.JobCreatedAt, &p.PodHasMachineAt, &p.MainContainerStartedAt, &p.CodeStartedAt,
		&p.RuntimeExitedAt, &p.StartedAt, &p.FinishedAt} {
		*at = utc(*at)
	}
	env := Envelope{
		EventID:       eventID,
		TenantID:      tenantID,
		OccurredAt:    occurredAt,
		Producer:      producer,
		SchemaVersion: TaskStatusReportSchemaVersion,
	}
	return env.Fields(p)
}

// utc returns t in UTC, or nil.
func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}
