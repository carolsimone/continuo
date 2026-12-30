package events

import (
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
)

// TaskDispatchSchemaVersion is the schema_version of task.dispatch:v1 entries.
const TaskDispatchSchemaVersion = 1

// TaskDispatch is the payload of a task.dispatch:v1 entry: one attempt of one
// task of a run, as run-controller decided it. KnownStatus is run-controller's view of the
// attempt when it wrote the entry, a value of the attempt_status vocabulary:
// dispatched on the first send and on every send before execution-controller
// acknowledged it, queued or running on a question about an acknowledged
// attempt. TimeoutSeconds is how long the attempt's container may run once
// its Job has started its pod. No retry budget travels: run-controller decides every
// retry.
type TaskDispatch struct {
	RunID        string              `json:"run_id"`
	TaskID       string              `json:"task_id"`
	Attempt      int32               `json:"attempt"`
	KnownStatus  model.AttemptStatus `json:"known_status"`
	ScheduleName string              `json:"schedule_name"`
	NodeKey      string              `json:"node_key"`
	ProjectName  string              `json:"project_name"`
	SchemaName   string              `json:"schema_name"`
	TableName    string              `json:"table_name"`
	NodeType     string              `json:"node_type"`
	Operation    string              `json:"operation"`
	ImageTag     string              `json:"image_tag"`
	// ImageDigest is the digest (sha256:<64 hex>) of the node's image in the
	// run's release, when that release named one; execution-controller then
	// runs the image by digest instead of by ImageTag. Absent when it named none.
	ImageDigest    string `json:"image_digest,omitempty"`
	SecretRef      string `json:"secret_ref"`
	JobName        string `json:"job_name"`
	TimeoutSeconds int64  `json:"timeout_seconds"`
	// MemoryBytes and CPUMillicores are the memory, in bytes, and the CPU, in
	// thousandths of a core, the node's contract asks for its Jobs, in the run's
	// release. Absent for one it does not ask for.
	MemoryBytes   int64 `json:"memory_bytes,omitempty"`
	CPUMillicores int64 `json:"cpu_millicores,omitempty"`
	// MemoryKills is how many earlier attempts of the task, in this run, were
	// killed at their memory limit (oom_killed), the same on every send of the
	// attempt. The worker gives the attempt twice the memory for each. Absent
	// when none was.
	MemoryKills int32 `json:"memory_kills,omitempty"`
	// ContentHash is the node's content_hash in the run's release. A python node's
	// harness recomputes it from what its image holds and refuses to run on a
	// mismatch. Empty when run-controller holds none.
	ContentHash string `json:"content_hash,omitempty"`
	// PlanReason is why run-controller chose Operation for this task, shown
	// beside the task. Empty when it states none.
	PlanReason string `json:"plan_reason,omitempty"`
	// DependentsCheck asks execution-controller to check the warehouse before a
	// seed's load. Absent on every other task.
	DependentsCheck *DependentsCheck `json:"dependents_check,omitempty"`
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false for this one task: an operator's full refresh, which
	// execution-controller runs with the plain seed command and its full
	// refresh macro, so dbt drops the table. Absent on every other task.
	OverridesFullRefreshSetting bool `json:"overrides_full_refresh_setting,omitempty"`
	// ReleaseID is the release the run runs on. TaskReadyAt is when the
	// attempt's task was ready to be dispatched, absent on a task that takes no
	// lease and on every attempt after a task's first, and DispatchedAt when the
	// attempt was dispatched, the same on every send of it. Both times are
	// run-controller's clock. The three are for node telemetry: nothing is
	// decided from them.
	ReleaseID    string     `json:"release_id,omitempty"`
	TaskReadyAt  *time.Time `json:"task_ready_at,omitempty"`
	DispatchedAt *time.Time `json:"dispatched_at,omitempty"`
}

// TaskDispatchFields renders p as the Redis fields of one task.dispatch:v1
// entry, its times in UTC. eventID is the id of the outbox row that carries the
// entry.
func TaskDispatchFields(eventID, tenantID, producer string, occurredAt time.Time, p TaskDispatch) (map[string]any, error) {
	p.TaskReadyAt, p.DispatchedAt = utc(p.TaskReadyAt), utc(p.DispatchedAt)
	env := Envelope{
		EventID:       eventID,
		TenantID:      tenantID,
		OccurredAt:    occurredAt,
		Producer:      producer,
		SchemaVersion: TaskDispatchSchemaVersion,
	}
	return env.Fields(p)
}
