package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// onWorker hands d to the worker, as a launch does.
func onWorker(t *testing.T, d *model.Deployment) *model.Deployment {
	t.Helper()
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	return d
}

// taskWithTimeout is an attempt of a task whose timeout is seconds long (0
// when nothing says how long), handed to the worker.
func taskWithTimeout(t *testing.T, seconds int64) *model.Deployment {
	t.Helper()
	cmd := deployableCmd()
	cmd.TimeoutSeconds = seconds
	return onWorker(t, model.NewDeployment(cmd, nil, time.Now()))
}

// stoppedAtDeadline is the exit record of an attempt Kubernetes stopped at its
// Job's deadline, whose main container ended by SIGTERM.
func stoppedAtDeadline() model.ExitRecord {
	return model.ExitRecord{Ending: pkgmodel.WorkerEndingDeadlineExceeded, Digest: "sha256:late",
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 143, Reason: "Error"}}}
}

// deadlineOf is the message of a task's attempt stopped at its deadline, whose
// timeout reads timeout.
func deadlineOf(timeout string) string {
	return "stopped at its deadline: its timeout of " + timeout + ", plus the time its pod was given to start"
}

// A task's attempt stopped at its deadline says so, with the task's timeout,
// and that its pod's time to start came on top, since the attempt ran longer
// than its timeout. What the container or the worker said does not replace it.
func TestATaskStoppedAtItsDeadlineNamesItsTimeout(t *testing.T) {
	noEnd := stoppedAtDeadline()
	noEnd.Containers = nil
	judged := noEnd
	judged.PlatformText = "the Job ran past its deadline of 16m0s and Kubernetes had not stopped it"
	for name, rec := range map[string]model.ExitRecord{
		"the main container's end is on the record":      stoppedAtDeadline(),
		"no container's end is on the record":            noEnd,
		"the worker ended the Job Kubernetes left going": judged,
	} {
		t.Run(name, func(t *testing.T) {
			d := taskWithTimeout(t, 60)
			_, err := d.RecordExit(rec)
			require.NoError(t, err)
			assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonDeadlineExceeded}, model.Classify(d.Facts()))
			assert.Equal(t, deadlineOf("1 minute"), d.Facts().Message)
		})
	}
}

// The timeout is told in the largest unit that holds it whole.
func TestTheDeadlineMessageTellsTheTimeoutInWholeUnits(t *testing.T) {
	for seconds, want := range map[int64]string{
		1:     "1 second",
		90:    "90 seconds",
		60:    "1 minute",
		5400:  "90 minutes",
		3600:  "1 hour",
		86400: "24 hours",
	} {
		d := taskWithTimeout(t, seconds)
		_, err := d.RecordExit(stoppedAtDeadline())
		require.NoError(t, err)
		assert.Equal(t, deadlineOf(want), d.Facts().Message)
	}
}

// A Job with no timeout of a node says only that it was stopped at its
// deadline: a release check leg's node, a schema Job and a dependents drop,
// which run on the install's task timeout or a limit of their own, and an
// attempt rebuilt from a cancel that names no timeout.
func TestAJobWithNoNodeTimeoutNamesNoNumberAtItsDeadline(t *testing.T) {
	now := time.Now()
	leg := command.ValidationDeployTask{TenantID: "acme", ReleaseID: "r", NodeID: "n"}
	jobs := map[string]*model.Deployment{
		"validation":              model.NewValidationDeployment(leg, nil, now, false),
		"seed build":              model.NewSeedBuildDeployment(leg, nil, now),
		"compile":                 model.NewCompileDeployment(leg, nil, now),
		"table check":             model.NewTableCheckDeployment(leg, nil, now),
		"task of unknown timeout": model.NewDeployment(deployableCmd(), nil, now),
	}
	for _, mode := range model.WorkerJobModes() {
		job, err := model.NewWorkerJob(mode, command.WorkerJob{TenantID: "acme", CandidateSchema: "release_r"}, now)
		require.NoError(t, err)
		jobs[string(mode)] = job
	}
	for name, d := range jobs {
		t.Run(name, func(t *testing.T) {
			onWorker(t, d)
			_, err := d.RecordExit(stoppedAtDeadline())
			require.NoError(t, err)
			assert.Equal(t, "stopped at its deadline", d.Facts().Message)
		})
	}
}

// Only an attempt whose failure reason is deadline_exceeded gets the deadline
// message: one the worker stopped on request does not, and a container that
// named a more precise reason keeps its own message. A reason of a step the
// attempt does not run names nothing, so the deadline stands.
func TestOnlyAnAttemptThatFailedAtItsDeadlineSaysSo(t *testing.T) {
	stopped := taskWithTimeout(t, 60)
	require.NoError(t, stopped.Stop(time.Now()))
	rec := stoppedAtDeadline()
	rec.Ending = pkgmodel.WorkerEndingStopped
	_, err := stopped.RecordExit(rec)
	require.NoError(t, err)
	assert.True(t, model.Classify(stopped.Facts()).Stopped)
	assert.NotContains(t, stopped.Facts().Message, "deadline")

	const kept = "seed_full_refresh_kept_table: dbt kept the table of analytics.fx and only inserted its rows (INSERT)"
	named := stoppedAtDeadline()
	named.Containers[0].Message = kept
	cmd := deployableCmd()
	cmd.TimeoutSeconds, cmd.OverridesFullRefreshSetting = 60, true
	refresh := onWorker(t, model.NewDeployment(cmd, nil, time.Now()))
	_, err = refresh.RecordExit(named)
	require.NoError(t, err)
	assert.Equal(t, pkgmodel.FailureReasonSeedFullRefreshKeptTable, model.Classify(refresh.Facts()).Reason)
	assert.Equal(t, kept, refresh.Facts().Message)

	plain := taskWithTimeout(t, 60)
	_, err = plain.RecordExit(named)
	require.NoError(t, err)
	assert.Equal(t, pkgmodel.FailureReasonDeadlineExceeded, model.Classify(plain.Facts()).Reason)
	assert.Equal(t, deadlineOf("1 minute"), plain.Facts().Message)
}

// A container that failed and of which Kubernetes says only Error gives its
// exit code as the message, the main container and a failed init container
// alike. A container that left a message, or a reason that says more than
// Error, keeps its words, and the termination reason stays as Kubernetes gave it.
func TestAContainerThatSaysOnlyErrorGivesItsExitCode(t *testing.T) {
	for name, c := range map[string]struct {
		end  model.ContainerEnd
		want string
	}{
		"only Error":                   {model.ContainerEnd{Name: "dbt-job", ExitCode: 3, Reason: "Error"}, "exited with code 3"},
		"only Error, in an init":       {model.ContainerEnd{Name: "compile", Init: true, ExitCode: 2, Reason: "Error"}, "exited with code 2"},
		"Error and a message":          {model.ContainerEnd{Name: "dbt-job", ExitCode: 3, Reason: "Error", Message: "boom"}, "Error: boom"},
		"a reason that says more":      {model.ContainerEnd{Name: "dbt-job", ExitCode: 137, Reason: "OOMKilled"}, "OOMKilled"},
		"a message and no reason":      {model.ContainerEnd{Name: "dbt-job", ExitCode: 3, Message: "boom"}, "boom"},
		"neither a message nor reason": {model.ContainerEnd{Name: "dbt-job", ExitCode: 3}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			c.end.Terminated = true
			d := taskWithTimeout(t, 60)
			_, err := d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:exit", Containers: []model.ContainerEnd{c.end}})
			require.NoError(t, err)
			assert.Equal(t, c.want, d.Facts().Message)
			assert.Equal(t, c.end.Reason, d.Facts().TerminationReason)
		})
	}
}
