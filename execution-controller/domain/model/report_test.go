package model

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
)

func TestReportOf_AQueuedAttemptIsQueuedWhenItWasAccepted(t *testing.T) {
	accepted := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString(), Attempt: 1}, nil, accepted)

	r := d.ReportOf(pkgmodel.AttemptStatusQueued, "ignored")

	assert.Equal(t, Report{Status: pkgmodel.AttemptStatusQueued, QueuedAt: &accepted}, r, "only a failure carries an error message")
}

// A report carries every fact seen of the attempt: a failure its reason and
// message, a finished attempt its run time.
func TestReportOf_CarriesEveryFactSeenOfTheAttempt(t *testing.T) {
	accepted := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	created, placed := accepted.Add(380*time.Millisecond), accepted.Add(900*time.Millisecond)
	started, finished := accepted.Add(4*time.Second), accepted.Add(31*time.Second)
	code := int32(137)
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, accepted)
	telemetry := workerconn.Telemetry{JobCreatedAt: &created, PodHasMachineAt: &placed, PodName: "job-1-x", MachineName: "machine-1"}
	d.Observe(AttemptFacts{Telemetry: telemetry, StartedAt: &started, FinishedAt: &finished, ExitCode: &code, LogKey: "logs/k",
		RunResultsKey: "results/k", ParseCache: "degraded", ParseCacheReason: "missing", Reason: pkgmodel.FailureReasonOOMKilled})

	r := d.ReportOf(pkgmodel.AttemptStatusFailed, "OOMKilled")

	secs := 27.0
	assert.Equal(t, Report{Status: pkgmodel.AttemptStatusFailed, QueuedAt: &accepted, Telemetry: telemetry,
		StartedAt: &started, FinishedAt: &finished,
		ExecutionSeconds: &secs, ExitCode: &code, FailureReason: pkgmodel.FailureReasonOOMKilled, ErrorMessage: "OOMKilled",
		LogKey: "logs/k", RunResultsKey: "results/k", ParseCache: "degraded", ParseCacheReason: "missing"}, r)
}

// An attempt whose main container was seen running, and whose exit record then
// tells neither its start nor its end, is reported with no end and no duration:
// only its start and its exit code are known.
func TestReportOf_AnEndWithNoTimeGivesNoDuration(t *testing.T) {
	accepted := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	started := accepted.Add(4 * time.Second)
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, accepted)
	d.Observe(AttemptFacts{StartedAt: &started})
	d.Observe(ExitRecord{Ending: pkgmodel.WorkerEndingKilledBySignal, Containers: []ContainerEnd{
		{Name: "dbt-job", Terminated: true, ExitCode: 137, Reason: "ContainerStatusUnknown"}}}.Facts(false))

	r := d.ReportOf(pkgmodel.AttemptStatusFailed, "ContainerStatusUnknown")

	assert.Equal(t, &started, r.StartedAt)
	assert.Equal(t, new(int32(137)), r.ExitCode)
	assert.Nil(t, r.FinishedAt)
	assert.Nil(t, r.ExecutionSeconds)
}

// The report last emitted is kept with the attempt.
func TestDeployment_RecordReportKeepsTheLastReport(t *testing.T) {
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, time.Now())
	assert.Nil(t, d.LastReport())
	d.RecordReport(Report{Status: pkgmodel.AttemptStatusQueued})
	d.RecordReport(Report{Status: pkgmodel.AttemptStatusRunning})
	assert.Equal(t, &Report{Status: pkgmodel.AttemptStatusRunning}, d.LastReport())
}

// The report of an attempt that ended carries the whole of its node telemetry.
// The attempt then keeps all of it but the query list: execution-controller
// never deletes an attempt, and a query list does not stay for good.
func TestDeployment_TheQueryListLeavesWithTheReport(t *testing.T) {
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, time.Now())
	totals := []pkgmodel.QueryTotals{{Kind: "SELECT", Count: 1, Time: time.Second}}
	whole := &pkgmodel.NodeTelemetry{MemoryPeakBytes: new(int64(268435456)), WarehouseTime: new(time.Second), QueryTotals: totals,
		Queries: []pkgmodel.ListedQuery{{Position: 1, Kind: "SELECT", Table: "analytics.orders", Time: time.Second}}}
	d.Observe(AttemptFacts{NodeTelemetry: whole})

	r := d.ReportOf(pkgmodel.AttemptStatusSucceeded, "")
	d.RecordReport(r)

	assert.Equal(t, whole, r.NodeTelemetry)
	assert.Len(t, r.NodeTelemetry.Queries, 1, "the report keeps its list")
	kept := &pkgmodel.NodeTelemetry{MemoryPeakBytes: new(int64(268435456)), WarehouseTime: new(time.Second), QueryTotals: totals}
	assert.Equal(t, kept, d.LastReport().NodeTelemetry)
	assert.Equal(t, kept, d.Facts().NodeTelemetry)
}

// A stopped attempt reports what was seen of it and no failure.
func TestReportOf_AStoppedAttemptCarriesItsFactsButNoFailure(t *testing.T) {
	accepted := time.Date(2026, 10, 23, 9, 0, 0, 0, time.UTC)
	started, finished := accepted.Add(4*time.Second), accepted.Add(31*time.Second)
	stop := accepted.Add(30 * time.Second)
	code := int32(143)
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, accepted)
	d.Observe(AttemptFacts{StartedAt: &started, FinishedAt: &finished, ExitCode: &code, LogKey: "logs/k", StopRequestedAt: &stop})

	r := d.ReportOf(pkgmodel.AttemptStatusStopped, "")

	secs := 27.0
	assert.Equal(t, Report{Status: pkgmodel.AttemptStatusStopped, QueuedAt: &accepted, StartedAt: &started, FinishedAt: &finished,
		ExecutionSeconds: &secs, ExitCode: &code, LogKey: "logs/k"}, r)
}

// A report carries the findings of the attempt's dependents check.
func TestReportOf_CarriesTheDependentsCheckFindings(t *testing.T) {
	accepted := time.Date(2026, 10, 20, 23, 1, 20, 0, time.UTC)
	findings := &seedreload.Findings{DropSemantics: "cascade", Completeness: "exact", Checked: true}
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, accepted)
	d.Observe(AttemptFacts{DependentsCheck: findings})

	r := d.ReportOf(pkgmodel.AttemptStatusSucceeded, "")

	assert.Same(t, findings, r.DependentsCheck)
}

// A stopped report carries the note it is given, such as since when an
// offline worker stayed away, and no failure reason; a succeeded one carries
// no message.
func TestAStoppedReportCarriesItsNote(t *testing.T) {
	d := NewDeployment(command.DeployTask{TaskID: uuid.NewString()}, nil, time.Now())
	stopped := d.ReportOf(pkgmodel.AttemptStatusStopped, "worker offline since 2026-12-08T10:15:00Z")
	assert.Equal(t, "worker offline since 2026-12-08T10:15:00Z", stopped.ErrorMessage)
	assert.Empty(t, stopped.FailureReason)
	assert.Empty(t, d.ReportOf(pkgmodel.AttemptStatusSucceeded, "ignored").ErrorMessage)
}

// A report written while the attempt goes on says queued until its main
// container started and running after that. None is written of an attempt that
// waits for its worker, was asked to stop or ended, nor of a release check's.
func TestInterimStatus_IsOfATasksAttemptThatGoesOn(t *testing.T) {
	reported := map[Status]pkgmodel.AttemptStatus{}
	for _, s := range AllStatuses() {
		d := ReconstituteProduction(uuid.New(), nil, command.DeployTask{TaskID: uuid.NewString()}, s, 0, 1,
			time.Now(), time.Now(), nil, nil, "", nil, AttemptFacts{})
		if status, ok := d.InterimStatus(); ok {
			reported[s] = status
		}
	}
	assert.Equal(t, map[Status]pkgmodel.AttemptStatus{
		StatusStarting: pkgmodel.AttemptStatusQueued,
		StatusRunning:  pkgmodel.AttemptStatusRunning,
	}, reported)

	check := ReconstituteValidation(uuid.New(), nil, command.ValidationDeployTask{}, StatusRunning, 0, 1,
		time.Now(), time.Now(), nil, nil, "", "", "", "", nil, AttemptFacts{})
	_, ok := check.InterimStatus()
	assert.False(t, ok)
}
