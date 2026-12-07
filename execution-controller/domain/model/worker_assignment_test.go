package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/seedreload"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A dbt task whose operation is run goes through the worker; every other Job
// kind stays on execution-controller's own path.
func TestOnlyAPlainDbtRunGoesToTheWorker(t *testing.T) {
	run := deployableCmd()
	for name, c := range map[string]struct {
		change func(*command.DeployTask)
		want   bool
	}{
		"a dbt model's run":         {func(*command.DeployTask) {}, true},
		"the run named by its word": {func(c *command.DeployTask) { c.Operation = "run" }, true},
		"a dbt snapshot's run":      {func(c *command.DeployTask) { c.NodeType = "dbt-snapshot" }, true},
		"a dbt seed's load":         {func(c *command.DeployTask) { c.NodeType = "dbt-seed" }, true},
		"a dbt test":                {func(c *command.DeployTask) { c.Operation = "test" }, false},
		"a dbt build":               {func(c *command.DeployTask) { c.Operation = "build" }, false},
		"a full refresh":            {func(c *command.DeployTask) { c.Operation = "full_refresh" }, false},
		"a Python node":             {func(c *command.DeployTask) { c.NodeType = "python-node" }, false},
		"an external node":          {func(c *command.DeployTask) { c.NodeType = "external" }, false},
		"a seed with a dependents check": {func(c *command.DeployTask) {
			c.NodeType = "dbt-seed"
			c.DependentsCheck = &seedreload.DependentsCheck{}
		}, false},
		"a seed with the load macro":  {func(c *command.DeployTask) { c.NodeType = "dbt-seed"; c.SeedLoadMacro = true }, false},
		"an override of full refresh": {func(c *command.DeployTask) { c.OverridesFullRefreshSetting = true }, false},
	} {
		cmd := run
		c.change(&cmd)
		assert.Equal(t, c.want, model.GoesToWorker(cmd), name)
	}
}

func assigned(t *testing.T) *model.Deployment {
	t.Helper()
	d := model.NewDeployment(deployableCmd(), nil, time.Now())
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", time.Now().Add(15*time.Minute)))
	return d
}

// Handing an attempt to the worker holds its Job capacity while no Job
// exists yet; the Job counts as created once the worker accepts the Run.
func TestAnAttemptHandedToTheWorkerHoldsCapacityUntilItEnds(t *testing.T) {
	d := assigned(t)
	assert.Equal(t, model.StatusStarting, d.Status())
	assert.True(t, d.RunsOnWorker())
	assert.Equal(t, "worker", d.WorkerID())
	assert.Nil(t, d.DeployedAt(), "no Job yet")
	at := time.Now()
	assert.True(t, d.MarkAccepted(at))
	assert.Equal(t, at, *d.DeployedAt())
	assert.False(t, d.MarkAccepted(at.Add(time.Minute)), "accepting again changes nothing")
}

func TestOnlyAReservedAttemptIsHandedToTheWorker(t *testing.T) {
	d := model.NewDeployment(deployableCmd(), nil, time.Now())
	assert.Error(t, d.AssignToWorker("worker", time.Now()))
	v := model.NewValidationDeployment(command.ValidationDeployTask{}, nil, time.Now(), false)
	require.NoError(t, v.Reserve())
	assert.Error(t, v.AssignToWorker("worker", time.Now()), "only a task's attempt")
}

// The exit record is recorded once: its facts, its ending and its digest.
func TestAnExitRecordIsRecordedOnce(t *testing.T) {
	d := assigned(t)
	exit := int32(1)
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:aa",
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: exit}}}
	recorded, err := d.RecordExit(rec)
	require.NoError(t, err)
	assert.True(t, recorded)
	assert.Equal(t, "sha256:aa", d.ExitDigest())
	assert.Equal(t, pkgmodel.WorkerEndingNone, d.ExitEnding())
	assert.Equal(t, pkgmodel.FailureReasonExitCode, model.Classify(d.Facts()).Reason)

	again, err := d.RecordExit(rec)
	require.NoError(t, err)
	assert.False(t, again, "a repeated record changes nothing")
}

// A stop asked for before the record arrives makes a deleted Job the stop's
// doing.
func TestAJobDeletedAfterAStopIsStopped(t *testing.T) {
	d := assigned(t)
	effect, err := d.Stop(time.Now())
	require.NoError(t, err)
	assert.Equal(t, model.StopTerminate, effect)
	_, err = d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingVanished, Digest: "sha256:bb"})
	require.NoError(t, err)
	assert.True(t, model.Classify(d.Facts()).Stopped)
}

// An attempt whose Run was withdrawn before it was sent ends stopped at once:
// no Job of it can exist.
func TestAWithdrawnRunEndsTheAttemptStopped(t *testing.T) {
	d := assigned(t)
	require.NoError(t, d.StopWithdrawn(time.Now()))
	assert.Equal(t, model.StatusDone, d.Status())
	assert.Equal(t, model.OutcomeStopped, d.Outcome())

	other := model.NewDeployment(deployableCmd(), nil, time.Now())
	require.NoError(t, other.Reserve())
	require.NoError(t, other.MarkStarted(time.Now()))
	assert.Error(t, other.StopWithdrawn(time.Now()), "an attempt execution-controller started itself has no Run to withdraw")
}

// An ending that execution-controller's own Job watch classifies from
// Kubernetes' words (a memory kill, an eviction, the deadline, a lost node)
// is the stop's doing when it came after a stop was asked for, and the
// attempt's own failure when it came before, as that watch judges it.
func TestAClassifiedEndingAfterAStopIsStopped(t *testing.T) {
	for _, ending := range []pkgmodel.WorkerEnding{pkgmodel.WorkerEndingOutOfMemory, pkgmodel.WorkerEndingEvicted,
		pkgmodel.WorkerEndingDeadlineExceeded, pkgmodel.WorkerEndingNodeLost} {
		d := assigned(t)
		stopAt := time.Now()
		_, err := d.Stop(stopAt)
		require.NoError(t, err)
		after := stopAt.Add(2 * time.Second)
		_, err = d.RecordExit(model.ExitRecord{Ending: ending, Digest: "sha256:after",
			Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: ending != pkgmodel.WorkerEndingNodeLost,
				ExitCode: 137, FinishedAt: &after}}})
		require.NoError(t, err)
		assert.True(t, model.Classify(d.Facts()).Stopped, ending)

		early := assigned(t)
		before := time.Now().Add(-time.Minute)
		_, err = early.RecordExit(model.ExitRecord{Ending: ending, Digest: "sha256:before",
			Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 137, FinishedAt: &before}}})
		require.NoError(t, err)
		_, err = early.Stop(time.Now())
		require.NoError(t, err)
		want, _ := model.ReasonOfEnding(ending, false)
		assert.Equal(t, want, model.Classify(early.Facts()).Reason, ending)
	}
}

// The record of an acknowledged attempt of the worker that execution-controller
// lost is rebuilt waiting for the worker's answer to a Claim: it holds its Job
// capacity, belongs to the worker, and has no Job it knows of and no time by
// which the worker must create one.
func TestAClaimedAttemptAwaitsTheWorkersAnswer(t *testing.T) {
	d := model.NewClaimedDeployment(deployableCmd(), nil, "worker", time.Now())

	assert.Equal(t, model.StatusStarting, d.Status(), "it holds its Job capacity")
	assert.True(t, d.RunsOnWorker())
	assert.Equal(t, "worker", d.WorkerID())
	assert.True(t, d.AwaitsWorkerAcceptance())
	assert.Nil(t, d.StartBy())
	assert.True(t, d.AwaitingResult())
	assert.Empty(t, d.ExitDigest())
}

// The worker's answer that it holds nothing of the attempt ends the attempt
// lost, as an exit record of that ending does.
func TestAClaimedAttemptTheWorkerKnowsNothingOfIsLost(t *testing.T) {
	d := model.NewClaimedDeployment(deployableCmd(), nil, "worker", time.Now())

	recorded, err := d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:u", PlatformText: "nothing held"})

	require.NoError(t, err)
	assert.True(t, recorded)
	assert.Equal(t, pkgmodel.FailureReasonAttemptLost, model.Classify(d.Facts()).Reason)
}

// An accepted attempt whose Job is gone, with no exit record to say how it
// ended, is classified as one whose Job was deleted under the worker's watch.
func TestAnAcceptedAttemptWhoseJobIsGoneIsJobMissing(t *testing.T) {
	d := assigned(t)
	require.True(t, d.MarkAccepted(time.Now()))

	require.NoError(t, d.LoseJob("the Job is gone"))

	verdict := model.Classify(d.Facts())
	assert.Equal(t, pkgmodel.FailureReasonJobMissing, verdict.Reason)
	assert.False(t, verdict.Stopped)
	assert.Empty(t, d.ExitDigest(), "no exit record was stored")
}

// A Job lost after a stop was asked for is the stop's doing.
func TestAnAttemptAskedToStopWhoseJobIsGoneIsStopped(t *testing.T) {
	d := assigned(t)
	require.True(t, d.MarkAccepted(time.Now()))
	_, err := d.Stop(time.Now())
	require.NoError(t, err)

	require.NoError(t, d.LoseJob("the Job is gone"))

	assert.True(t, model.Classify(d.Facts()).Stopped)
}

// An attempt that has its exit record, or that is no attempt of the worker,
// loses no Job.
func TestOnlyAnAttemptAwaitingItsExitRecordLosesItsJob(t *testing.T) {
	answered := assigned(t)
	_, err := answered.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:a"})
	require.NoError(t, err)
	assert.Error(t, answered.LoseJob("gone"))

	own := model.NewDeployment(deployableCmd(), nil, time.Now())
	assert.Error(t, own.LoseJob("gone"))
}

// An attempt's id is a function of its task and its number, so the record
// execution-controller rebuilds for an attempt whose record it lost carries the
// id the Run intent gave the attempt's Job (the Job's attempt note), and a
// Claim of that id finds the Job. Another attempt, or another task, has
// another id.
func TestAnAttemptHasTheSameIdWheneverItsRecordIsBuilt(t *testing.T) {
	cmd := deployableCmd()
	first := model.NewDeployment(cmd, nil, time.Now())

	assert.Equal(t, first.ID(), model.NewDeployment(cmd, nil, time.Now().Add(time.Hour)).ID(), "the same attempt, built again")
	assert.Equal(t, first.ID(), model.NewClaimedDeployment(cmd, nil, "worker", time.Now()).ID(), "the record rebuilt for a Claim")
	assert.Equal(t, first.ID(), model.NewAdoptedDeployment(cmd, nil, time.Now()).ID())
	assert.Equal(t, first.ID(), model.AttemptID(cmd.TaskID, cmd.Attempt))

	next := cmd
	next.Attempt++
	assert.NotEqual(t, first.ID(), model.NewDeployment(next, nil, time.Now()).ID(), "another attempt of the task")
	other := cmd
	other.TaskID = "11111111-2222-3333-4444-555555555555"
	assert.NotEqual(t, first.ID(), model.NewDeployment(other, nil, time.Now()).ID(), "another task")
}
