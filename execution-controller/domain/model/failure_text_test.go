package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failedAttempt is a production attempt that failed on its worker and keeps
// every kind of failure text: a failure message in its facts, its log
// addresses, an error message and a last report that repeats them.
func failedAttempt(t *testing.T) *model.Deployment {
	t.Helper()
	deployed := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	started, finished, ended := deployed.Add(time.Second), deployed.Add(time.Minute), deployed.Add(2*time.Minute)
	exit := int32(1)
	errMsg := "Database Error: duplicate key value violates unique constraint (email)=(jane@example.com)"
	facts := model.AttemptFacts{
		StartedAt: &started, FinishedAt: &finished, ExitCode: &exit, FailedContainer: "dbt-job",
		Message: "container dbt-job exited 1",
		LogKey:  "logs/task-executions/shop/public/orders/a.log", RunResultsKey: "run-results/task-executions/shop/public/orders/a.json",
		LogMessage:  "duplicate key value violates unique constraint (email)=(jane@example.com)",
		CustomerLog: "s3://acme-logs/continuo-logs/dbt-orders/a/dbt-job.log", CustomerLogComplete: true,
		Reason: pkgmodel.FailureReasonExitCode, WorkerStop: model.WorkerStopOwnEnd,
	}
	d := model.ReconstituteProduction(uuid.New(), nil,
		command.DeployTask{TenantID: "acme", TaskID: uuid.NewString(), RunID: uuid.NewString(), JobName: "dbt-orders", NodeType: "dbt-model", Attempt: 2},
		model.StatusDone, 0, 3, deployed, deployed, &deployed, &errMsg, "failed", &ended, facts)
	d.HydrateWorker("edge", &deployed, pkgmodel.WorkerEndingNone, "sha256:exit")
	r := d.ReportOf(pkgmodel.AttemptStatusFailed, errMsg)
	d.RecordReport(r)
	return d
}

// Erasing an ended attempt's failure text removes its failure message, its
// log addresses, its error message and the same text in its last report, and
// keeps how it ended: status, outcome, times, exit code, reason, ending, the
// exit record's digest and the address of the customer's own copy.
func TestEraseFailureText_RemovesTheTextAndKeepsHowTheAttemptEnded(t *testing.T) {
	d := failedAttempt(t)
	before := d.Facts()

	erased, err := d.EraseFailureText()

	require.NoError(t, err)
	assert.Equal(t, []string{"logs/task-executions/shop/public/orders/a.log"}, erased.Logs)
	assert.Equal(t, []string{"run-results/task-executions/shop/public/orders/a.json"}, erased.ResultBlocks)
	assert.True(t, erased.Message)

	f := d.Facts()
	assert.Empty(t, f.Message)
	assert.Empty(t, f.LogMessage)
	assert.Empty(t, f.LogKey)
	assert.Empty(t, f.RunResultsKey)
	assert.Nil(t, d.ErrorMessage())
	rep := d.LastReport()
	require.NotNil(t, rep)
	assert.Empty(t, rep.ErrorMessage)
	assert.Empty(t, rep.LogKey)
	assert.Empty(t, rep.RunResultsKey)

	assert.Equal(t, model.StatusDone, d.Status())
	assert.Equal(t, "failed", d.Outcome())
	assert.NotNil(t, d.OutcomeAt())
	assert.NotNil(t, d.DeployedAt())
	assert.Equal(t, before.StartedAt, f.StartedAt)
	assert.Equal(t, before.FinishedAt, f.FinishedAt)
	assert.Equal(t, before.ExitCode, f.ExitCode)
	assert.Equal(t, before.Reason, f.Reason)
	assert.Equal(t, before.FailedContainer, f.FailedContainer)
	assert.Equal(t, before.CustomerLog, f.CustomerLog)
	assert.True(t, f.CustomerLogComplete)
	assert.Equal(t, pkgmodel.WorkerEndingNone, d.ExitEnding())
	assert.Equal(t, "sha256:exit", d.ExitDigest())
	assert.Equal(t, pkgmodel.AttemptStatusFailed, rep.Status)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, rep.FailureReason)
	assert.Equal(t, before.ExitCode, rep.ExitCode)
}

// A second failed-log erasure finds nothing left to erase and changes nothing.
func TestEraseFailureText_ASecondFailedLogErasureErasesNothing(t *testing.T) {
	d := failedAttempt(t)
	_, err := d.EraseFailureText()
	require.NoError(t, err)
	facts, report := d.Facts(), *d.LastReport()

	again, err := d.EraseFailureText()

	require.NoError(t, err)
	assert.True(t, again.Empty())
	assert.Equal(t, facts, d.Facts())
	assert.Equal(t, report, *d.LastReport())
	assert.True(t, d.FailureText().Empty())
}

// A release check leg's node keeps its log and result block addresses in
// its outcome columns too; each address is named once.
func TestEraseFailureText_ALegsNodeLosesItsOutcomeAddresses(t *testing.T) {
	ended := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	logKey, results := "logs/task-executions/shop/public/fct_orders/v.log", "run-results/task-executions/shop/public/fct_orders/v.json"
	d := model.ReconstituteValidation(uuid.New(), nil,
		command.ValidationDeployTask{TenantID: "acme", ReleaseID: "rel-7", NodeID: "model.shop.fct_orders", JobName: "val-fct-orders"},
		model.StatusDone, 0, 3, ended, ended, &ended, nil, "failed", logKey, results, "", &ended,
		model.AttemptFacts{LogKey: logKey, RunResultsKey: results, LogMessage: "column jane@example.com does not exist"})

	require.Equal(t, []string{logKey}, d.FailureText().Logs)
	erased, err := d.EraseFailureText()

	require.NoError(t, err)
	assert.Equal(t, []string{logKey}, erased.Logs)
	assert.Equal(t, []string{results}, erased.ResultBlocks)
	assert.True(t, erased.Message)
	assert.Empty(t, d.DBTLogURI())
	assert.Empty(t, d.DBTRunResultsURI())
	assert.Empty(t, d.Facts().LogMessage)
	assert.Equal(t, "failed", d.Outcome())
}

// An attempt that has not ended can still be given failure text, so its
// failed-log erasure is refused.
func TestEraseFailureText_RefusesAnAttemptThatHasNotEnded(t *testing.T) {
	d := model.NewDeployment(command.DeployTask{TenantID: "acme", TaskID: uuid.NewString(), RunID: uuid.NewString()}, nil, time.Now())

	_, err := d.EraseFailureText()

	assert.Error(t, err)
	assert.False(t, d.Ended())
}

// A deployment has ended in each status it never leaves: done, failed and
// skipped.
func TestStatusEnded_IsTheStatusesWithNoWayOut(t *testing.T) {
	for _, s := range model.AllStatuses() {
		want := s == model.StatusDone || s == model.StatusFailed || s == model.StatusSkipped
		assert.Equal(t, want, s.Ended(), s)
	}
}
