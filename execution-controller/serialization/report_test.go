package serialization

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/stretchr/testify/assert"
)

// A report is emitted, and kept, as its task.status.updated:v1 payload; a
// failure names its reason's class, and the payload reads back as the report.
func TestReport_IsEmittedAsItsPayloadAndReadsBack(t *testing.T) {
	queued := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	created, placed := queued.Add(380*time.Millisecond), queued.Add(900*time.Millisecond)
	started, coding, exited := queued.Add(4318*time.Millisecond), queued.Add(12655*time.Millisecond), queued.Add(31902*time.Millisecond)
	code, secs := int32(1), 12.5
	cmd := command.DeployTask{RunID: "run-1", TaskID: "task-1", Attempt: 2, JobName: "svc-sch-tbl-7f3e1a2b-r2"}
	r := model.Report{Status: pkgmodel.AttemptStatusFailed, QueuedAt: &queued,
		Telemetry: workerconn.Telemetry{JobCreatedAt: &created, PodHasMachineAt: &placed,
			PodName: "svc-sch-tbl-7f3e1a2b-r2-x7k2m", MachineName: "machine-1", MemoryLimitBytes: 1 << 30,
			MainContainerStartedAt: &started, CodeStartedAt: &coding, RuntimeExitedAt: &exited},
		NodeTelemetry: &pkgmodel.NodeTelemetry{CPUTime: new(1500 * time.Millisecond)},
		ExitCode:      &code, ExecutionSeconds: &secs,
		FailureReason: pkgmodel.FailureReasonExitCode, ErrorMessage: "boom", LogKey: "logs/k"}

	p := ReportFromDomain(cmd, r)

	assert.Equal(t, pkgevents.TaskStatusReport{RunID: "run-1", TaskID: "task-1", Attempt: 2, JobName: "svc-sch-tbl-7f3e1a2b-r2",
		Status: "failed", QueuedAt: &queued, JobCreatedAt: &created, PodHasMachineAt: &placed,
		PodName: "svc-sch-tbl-7f3e1a2b-r2-x7k2m", MachineName: "machine-1", MemoryLimitBytes: 1 << 30,
		MainContainerStartedAt: &started, CodeStartedAt: &coding, RuntimeExitedAt: &exited,
		NodeTelemetry: &pkgevents.NodeTelemetry{CPUTimeSeconds: new(1.5)}, ExitCode: &code, ExecutionSeconds: &secs,
		FailureClass: "task", FailureReason: "exit_code", ErrorMessage: "boom", LogS3Key: "logs/k"}, p)
	assert.Equal(t, r, ReportToDomain(p))
}

// The findings of a seed's dependents check ride on the report as its dependents_check
// and read back as the same findings.
func TestReport_CarriesTheDependentsCheckFindings(t *testing.T) {
	cmd := command.DeployTask{RunID: "run-1", TaskID: "task-1", JobName: "svc-sch-tbl-7f3e1a2b-r0"}
	findings := &seedreload.Findings{DropSemantics: "cascade", Completeness: "exact", Checked: true,
		Dependents: []seedreload.Dependent{{Schema: "bi", Name: "fx_rates_report", Kind: "view", Owner: "bi", Depth: 1, Allowed: true}}}
	r := model.Report{Status: pkgmodel.AttemptStatusSucceeded, DependentsCheck: findings}

	p := ReportFromDomain(cmd, r)

	assert.Equal(t, pkgevents.DependentsCheckFindingsOf(findings), p.DependentsCheck)
	assert.Equal(t, r, ReportToDomain(p))
	assert.Nil(t, ReportFromDomain(cmd, model.Report{Status: pkgmodel.AttemptStatusQueued}).DependentsCheck)
}
