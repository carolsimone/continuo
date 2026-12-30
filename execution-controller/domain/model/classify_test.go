package model_test

import (
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		name  string
		facts model.AttemptFacts
		want  model.Verdict
	}{
		{"exit 0", model.AttemptFacts{ExitCode: code(0)},
			model.Verdict{Succeeded: true}},
		{"exit 0 but dbt matched no node", model.AttemptFacts{ExitCode: code(0), NothingToDo: true},
			model.Verdict{Reason: pkgmodel.FailureReasonDbtNothingToDo}},
		{"killed for memory", model.AttemptFacts{ExitCode: code(137), TerminationReason: "OOMKilled"},
			model.Verdict{Reason: pkgmodel.FailureReasonOOMKilled}},
		{"evicted, as the worker's ending says", model.AttemptFacts{ExitCode: code(137), EndingReason: pkgmodel.FailureReasonEvicted},
			model.Verdict{Reason: pkgmodel.FailureReasonEvicted}},
		{"past the Job's deadline, as the worker's ending says", model.AttemptFacts{ExitCode: code(143), EndingReason: pkgmodel.FailureReasonDeadlineExceeded},
			model.Verdict{Reason: pkgmodel.FailureReasonDeadlineExceeded}},
		{"non-zero exit", model.AttemptFacts{ExitCode: code(1), FailedContainer: "dbt-job"},
			model.Verdict{Reason: pkgmodel.FailureReasonExitCode}},
		{"an init container failed in place of the main one", model.AttemptFacts{ExitCode: code(2), FailedContainer: "compile"},
			model.Verdict{Reason: pkgmodel.FailureReasonExitCode}},
		{"the Job succeeded with no pod left to read", model.AttemptFacts{JobSucceeded: true},
			model.Verdict{Succeeded: true}},
		{"gone before its main container terminated", model.AttemptFacts{StartedAt: at(4)},
			model.Verdict{Reason: pkgmodel.FailureReasonNodeLost}},
		{"gone before it started", model.AttemptFacts{},
			model.Verdict{Reason: pkgmodel.FailureReasonNodeLost}},
		{"no machine within the machine timeout, as the worker's ending says", model.AttemptFacts{EndingReason: pkgmodel.FailureReasonMachineTimeout},
			model.Verdict{Reason: pkgmodel.FailureReasonMachineTimeout}},
		{"ended by execution-controller at the start timeout", model.AttemptFacts{Reason: pkgmodel.FailureReasonStartTimeout},
			model.Verdict{Reason: pkgmodel.FailureReasonStartTimeout}},
		{"a decided reason wins over what the pod showed", model.AttemptFacts{ExitCode: code(1), Reason: pkgmodel.FailureReasonImagePull},
			model.Verdict{Reason: pkgmodel.FailureReasonImagePull}},
	}
	for _, c := range cases {
		got := model.Classify(c.facts)
		assert.Equal(t, c.want, got, c.name)
		if !got.Succeeded {
			assert.True(t, got.Reason.Class().IsValid(), "%s: %s names a class", c.name, got.Reason)
		}
	}
}

// The worker's exit record says whether a stop ended the attempt: one the
// stop ended is stopped, unless a reason was decided before the stop, and one
// that reached its own end first keeps its success or failure.
func TestClassify_TheWorkersRecordSaysWhetherTheStopEndedTheAttempt(t *testing.T) {
	stoppedBy := func(f model.AttemptFacts, stop model.WorkerStop) model.AttemptFacts {
		f.StopRequestedAt, f.WorkerStop = at(60), stop
		return f
	}
	cases := []struct {
		name  string
		facts model.AttemptFacts
		want  model.Verdict
	}{
		{"stopped by the worker, killed by SIGTERM", stoppedBy(model.AttemptFacts{StartedAt: at(4), ExitCode: code(143), FailedContainer: "dbt-job"}, model.WorkerStopStopped),
			model.Verdict{Stopped: true}},
		{"stopped by the worker before it started", stoppedBy(model.AttemptFacts{}, model.WorkerStopStopped),
			model.Verdict{Stopped: true}},
		{"a reason decided before the stop stands", stoppedBy(model.AttemptFacts{Reason: pkgmodel.FailureReasonStartTimeout}, model.WorkerStopStopped),
			model.Verdict{Reason: pkgmodel.FailureReasonStartTimeout}},
		{"failed on its own before the stop reached the worker", stoppedBy(model.AttemptFacts{ExitCode: code(1), FailedContainer: "dbt-job"}, model.WorkerStopOwnEnd),
			model.Verdict{Reason: pkgmodel.FailureReasonExitCode}},
		{"succeeded before the stop reached the worker", stoppedBy(model.AttemptFacts{ExitCode: code(0)}, model.WorkerStopOwnEnd),
			model.Verdict{Succeeded: true}},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, model.Classify(c.facts), c.name)
	}
}
