package model

import (
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
)

// TaskAttemptOf names the attempt of a task cmd runs, as its Run intent hands
// it to the worker.
func TaskAttemptOf(cmd command.DeployTask) *workerconn.TaskAttempt {
	return &workerconn.TaskAttempt{TenantID: cmd.TenantID, ProjectName: cmd.ProjectName, SchemaName: cmd.SchemaName,
		TableName: cmd.TableName, ScheduleName: cmd.ScheduleName, RunID: cmd.RunID, TaskID: cmd.TaskID, Number: cmd.Attempt,
		ReleaseID: cmd.ReleaseID, TaskReadyAt: cmd.TaskReadyAt, DispatchedAt: cmd.DispatchedAt}
}
