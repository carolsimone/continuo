package serialization

import (
	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/num"
)

// ReportFromDomain renders the report of the attempt cmd runs as its
// task.status.updated:v1 payload, which is also what deployments.last_report
// keeps. A failure names its reason's class.
func ReportFromDomain(cmd command.DeployTask, r model.Report) pkgevents.TaskStatusReport {
	p := pkgevents.TaskStatusReport{
		RunID: cmd.RunID, TaskID: cmd.TaskID, Attempt: num.ClampInt32(cmd.Attempt), JobName: cmd.JobName,
		Status: r.Status, QueuedAt: r.QueuedAt, JobCreatedAt: r.Telemetry.JobCreatedAt, PodHasMachineAt: r.Telemetry.PodHasMachineAt,
		PodName: r.Telemetry.PodName, MachineName: r.Telemetry.MachineName, MemoryLimitBytes: r.Telemetry.MemoryLimitBytes,
		MainContainerStartedAt: r.Telemetry.MainContainerStartedAt,
		CodeStartedAt:          r.Telemetry.CodeStartedAt, RuntimeExitedAt: r.Telemetry.RuntimeExitedAt,
		NodeTelemetry: pkgevents.NodeTelemetryOf(r.NodeTelemetry), StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
		ExecutionSeconds: r.ExecutionSeconds, ExitCode: r.ExitCode,
		ErrorMessage: r.ErrorMessage, LogS3Key: r.LogKey, RunResultsURI: r.RunResultsKey,
		ParseCache: r.ParseCache, ParseCacheReason: r.ParseCacheReason,
		DependentsCheck: pkgevents.DependentsCheckFindingsOf(r.DependentsCheck),
	}
	if r.FailureReason != "" {
		p.FailureReason, p.FailureClass = string(r.FailureReason), string(r.FailureReason.Class())
	}
	return p
}

// ReportToDomain reads a stored report back.
func ReportToDomain(p pkgevents.TaskStatusReport) model.Report {
	return model.Report{
		Status: p.Status, QueuedAt: p.QueuedAt, Telemetry: workerconn.Telemetry{JobCreatedAt: p.JobCreatedAt,
			PodHasMachineAt: p.PodHasMachineAt, PodName: p.PodName, MachineName: p.MachineName, MemoryLimitBytes: p.MemoryLimitBytes,
			MainContainerStartedAt: p.MainContainerStartedAt, CodeStartedAt: p.CodeStartedAt, RuntimeExitedAt: p.RuntimeExitedAt},
		NodeTelemetry: p.NodeTelemetry.ToDomain(), StartedAt: p.StartedAt, FinishedAt: p.FinishedAt,
		ExecutionSeconds: p.ExecutionSeconds, ExitCode: p.ExitCode, FailureReason: pkgmodel.FailureReason(p.FailureReason),
		ErrorMessage: p.ErrorMessage, LogKey: p.LogS3Key, RunResultsKey: p.RunResultsURI,
		ParseCache: p.ParseCache, ParseCacheReason: p.ParseCacheReason,
		DependentsCheck: p.DependentsCheck.ToDomain(),
	}
}
