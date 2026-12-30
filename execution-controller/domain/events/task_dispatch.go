package events

import (
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/google/uuid"
)

// TaskDispatch is the parsed task.dispatch:v1 payload: one attempt of one
// task as run-controller decided it, with run-controller's view of the attempt (KnownStatus).
// Only RunID, TaskID and Attempt are known to be valid; the other fields are
// as run-controller wrote them. TenantID is the tenant of the dispatch's envelope.
type TaskDispatch struct {
	TenantID     string
	RunID        uuid.UUID
	TaskID       uuid.UUID
	Attempt      int
	KnownStatus  pkgmodel.AttemptStatus
	ScheduleName string
	ProjectName  string
	SchemaName   string
	TableName    string
	NodeType     string
	Operation    string
	ImageTag     string
	// ImageDigest is the digest of the node's image when the run's release
	// named one; the Job then runs the image by digest. Empty otherwise.
	ImageDigest    string
	ContentHash    string
	SecretRef      string
	JobName        string
	TimeoutSeconds int64
	// Asked is the memory and the CPU the node's contract asks for its Jobs; a
	// field it does not ask for is 0.
	Asked pkgmodel.JobAmounts
	// MemoryKills is how many earlier attempts of the task, in the run, were
	// killed at their memory limit.
	MemoryKills int32
	// DependentsCheck is the check a seed's pod runs against the warehouse
	// before the load that creates its table again; nil for every other task.
	DependentsCheck *seedreload.DependentsCheck
	// OverridesFullRefreshSetting is true when the seed's load overrides its
	// +full_refresh: false for this task: the team container runs the plain
	// seed command over a copy of the project that holds the full refresh
	// macro, so dbt creates the table again: on Postgres and DuckDB it drops it, on
	// Trino the seed load macro replaces it. False on every other task.
	OverridesFullRefreshSetting bool
	// ReleaseID, TaskReadyAt and DispatchedAt are the release of the run and the
	// attempt's two moments, for its node telemetry, as command.DeployTask keeps
	// them.
	ReleaseID    string
	TaskReadyAt  *time.Time
	DispatchedAt *time.Time
}

// Command is the deploy command of the dispatched attempt.
func (d TaskDispatch) Command() command.DeployTask {
	return command.DeployTask{
		TenantID: d.TenantID, TaskID: d.TaskID.String(), RunID: d.RunID.String(), ScheduleName: d.ScheduleName,
		ProjectName: d.ProjectName, SchemaName: d.SchemaName, TableName: d.TableName, JobName: d.JobName,
		NodeType: d.NodeType, ImageTag: d.ImageTag, ImageDigest: d.ImageDigest, SecretRef: d.SecretRef, Attempt: d.Attempt,
		Operation: d.Operation, TimeoutSeconds: d.TimeoutSeconds, Asked: d.Asked, MemoryKills: d.MemoryKills, ContentHash: d.ContentHash,
		DependentsCheck: d.DependentsCheck, OverridesFullRefreshSetting: d.OverridesFullRefreshSetting,
		ReleaseID: d.ReleaseID, TaskReadyAt: d.TaskReadyAt, DispatchedAt: d.DispatchedAt,
	}
}
