package model_test

import (
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgconfig "github.com/carolsimone/continuo/pkg/config"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
	assert.Error(t, v.AssignToWorker("worker", time.Now()), "a leg's node waiting for capacity is not handed over")
}

// Every release check leg's node goes to the worker, as a task's attempt does,
// and the worker's reports, its unanswered Runs and its offline spells judge
// it; an offline worker's leg fails once no pod of it can run, since nobody
// else retries it.
func TestEveryLegsNodeGoesToTheWorker(t *testing.T) {
	now := time.Now()
	for _, d := range []*model.Deployment{
		model.NewValidationDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "r", NodeID: "n"}, nil, now, false),
		model.NewSeedBuildDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "r", NodeID: "n"}, nil, now),
		model.NewCompileDeployment(command.ValidationDeployTask{TenantID: "acme", ReleaseID: "r", NodeID: "n"}, nil, now),
	} {
		mode := d.Mode()
		assert.Contains(t, model.WorkerModes(), mode)
		assert.Contains(t, model.UnansweredRunModes(), mode)
		assert.True(t, mode.SettledWhileOffline(), mode)
		require.NoError(t, d.Reserve())
		require.NoError(t, d.AssignToWorker("worker", now.Add(15*time.Minute)), mode)
		assert.True(t, d.RunsOnWorker(), mode)
		d.MarkAccepted(now)
		note, err := d.FailWhileOffline(now.Add(-time.Hour))
		require.NoError(t, err, mode)
		assert.Contains(t, note, "worker offline since")
		assert.Equal(t, pkgmodel.FailureReasonWorkerOffline, model.Classify(d.Facts()).Reason, mode)
	}
	assert.False(t, model.ModeProduction.SettledWhileOffline(), "a task's attempt is retried by run-controller")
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
	err := d.Stop(time.Now())
	require.NoError(t, err)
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
	assert.Error(t, other.StopWithdrawn(time.Now()), "an attempt not handed to the worker has no Run to withdraw")
}

// The worker sees its own stop and the attempt's own end in its own cluster,
// in order, so its exit record decides which came first: an ending other
// than stopped is the attempt's own result, even when execution-controller
// asked for the stop before the container's end by its own clock, and the
// ending stopped makes the attempt stopped.
func TestAWorkerEndingOtherThanStoppedIsTheAttemptsOwnResult(t *testing.T) {
	stopped := func(t *testing.T) *model.Deployment {
		t.Helper()
		d := assigned(t)
		err := d.Stop(time.Now())
		require.NoError(t, err)
		return d
	}
	after := time.Now().Add(2 * time.Second)
	for _, ending := range []pkgmodel.WorkerEnding{pkgmodel.WorkerEndingOutOfMemory, pkgmodel.WorkerEndingEvicted,
		pkgmodel.WorkerEndingDeadlineExceeded, pkgmodel.WorkerEndingNodeLost} {
		d := stopped(t)
		_, err := d.RecordExit(model.ExitRecord{Ending: ending, Digest: "sha256:after",
			Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: ending != pkgmodel.WorkerEndingNodeLost,
				ExitCode: 137, FinishedAt: &after}}})
		require.NoError(t, err)
		want, _ := model.ReasonOfEnding(ending)
		assert.Equal(t, model.Verdict{Reason: want}, model.Classify(d.Facts()), ending)
	}

	failed := stopped(t)
	_, err := failed.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:failed",
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 2, FinishedAt: &after}}})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonExitCode}, model.Classify(failed.Facts()),
		"a container that failed before the worker's stop reports its own failure")

	succeeded := stopped(t)
	_, err = succeeded.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Digest: "sha256:ok", JobSucceeded: true,
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 0, FinishedAt: &after}}})
	require.NoError(t, err)
	assert.True(t, model.Classify(succeeded.Facts()).Succeeded)

	byStop := stopped(t)
	_, err = byStop.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingStopped, Digest: "sha256:stopped",
		Containers: []model.ContainerEnd{{Name: "dbt-job", Terminated: true, ExitCode: 143, FinishedAt: &after}}})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(byStop.Facts()))
}

// A Run the worker refused because its run was stopped first (run_fenced)
// ends the attempt stopped, not failed; any other refusal fails it
// recipe_refused.
func TestARunFencedRefusalEndsTheAttemptStopped(t *testing.T) {
	fenced := assigned(t)
	_, err := fenced.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalRunFenced,
		Digest: "sha256:fenced"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(fenced.Facts()))

	refused := assigned(t)
	_, err = refused.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalRecipeUnsupported,
		Digest: "sha256:refused"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonRecipeRefused}, model.Classify(refused.Facts()))
}

// A Run the worker refused for a rule its recipe breaks fails the attempt
// recipe_refused, class invalid, which run-controller never retries, its
// message the worker's sentence naming the rule.
func TestARefusalForARuleOfTheRecipeFailsRecipeRefused(t *testing.T) {
	for _, rule := range []pkgmodel.WorkerRefusal{pkgmodel.WorkerRefusalRecipeUnsupported, pkgmodel.WorkerRefusalImageWithoutDigest,
		pkgmodel.WorkerRefusalImageNotAllowed, pkgmodel.WorkerRefusalDeadlineOverCap, pkgmodel.WorkerRefusalFolderRefused,
		pkgmodel.WorkerRefusalStampMismatch} {
		refused := assigned(t)
		sentence := "refused (" + string(rule) + "): the worker's sentence"
		_, err := refused.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: rule,
			PlatformText: sentence, Digest: "sha256:" + string(rule)})
		require.NoError(t, err, rule)
		v := model.Classify(refused.Facts())
		assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonRecipeRefused}, v, rule)
		assert.Equal(t, pkgmodel.FailureClassInvalid, v.Reason.Class(), rule)
		assert.Equal(t, sentence, refused.Facts().Message, rule)
	}
}

// A Run the worker got after its start-by time (start_by_passed) ran no Job:
// the attempt fails worker_offline, an infrastructure failure run-controller
// retries, or ends stopped when a stop was asked for.
func TestALateRunFailsWorkerOffline(t *testing.T) {
	late := assigned(t)
	_, err := late.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalStartByPassed,
		Digest: "sha256:late"})
	require.NoError(t, err)
	v := model.Classify(late.Facts())
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonWorkerOffline}, v)
	assert.Equal(t, pkgmodel.FailureClassInfra, v.Reason.Class())

	asked := assigned(t)
	err = asked.Stop(time.Now())
	require.NoError(t, err)
	_, err = asked.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalStartByPassed,
		Digest: "sha256:late-stopped"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(asked.Facts()))
}

// A Run the worker refused because its clock is more than 10 seconds off
// (clock_off) ran no Job: the attempt fails worker_not_ready, an
// infrastructure failure run-controller retries, or ends stopped when a stop
// was asked for.
func TestARunRefusedForAClockOffFailsWorkerNotReady(t *testing.T) {
	off := assigned(t)
	_, err := off.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalClockOff,
		PlatformText: "the worker's clock is 15s ahead of continuo's database clock", Digest: "sha256:clock"})
	require.NoError(t, err)
	v := model.Classify(off.Facts())
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonWorkerNotReady}, v)
	assert.Equal(t, pkgmodel.FailureClassInfra, v.Reason.Class())
	assert.Equal(t, "the worker's clock is 15s ahead of continuo's database clock", off.Facts().Message)

	asked := assigned(t)
	err = asked.Stop(time.Now())
	require.NoError(t, err)
	_, err = asked.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalClockOff,
		Digest: "sha256:clock-stopped"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(asked.Facts()))
}

// An attempt the worker holds nothing of (unknown_attempt) is lost, unless a
// stop was asked for: then a StopRun named it, and nothing of it can run, so
// it ends stopped.
func TestAnUnknownAttemptIsStoppedWhenAStopWasAskedFor(t *testing.T) {
	asked := assigned(t)
	err := asked.Stop(time.Now())
	require.NoError(t, err)
	_, err = asked.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:unknown"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(asked.Facts()))

	lost := assigned(t)
	_, err = lost.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:lost"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonAttemptLost}, model.Classify(lost.Facts()))
}

// The record of an acknowledged attempt of the worker that execution-controller
// lost is rebuilt waiting for the worker's answer to a Claim: it holds its Job
// capacity, belongs to the worker, has no Job it knows of, and takes the
// longest start timeout after the rebuild as its start-by time, the latest
// moment a Run of it written before the rebuild lets the worker create its
// Job, whatever start timeout that Run was written under.
func TestAClaimedAttemptAwaitsTheWorkersAnswer(t *testing.T) {
	now := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	d := model.NewClaimedDeployment(deployableCmd(), nil, "worker", now)

	assert.Equal(t, model.StatusStarting, d.Status(), "it holds its Job capacity")
	assert.True(t, d.RunsOnWorker())
	assert.Equal(t, "worker", d.WorkerID())
	assert.True(t, d.AwaitsWorkerAcceptance())
	require.NotNil(t, d.StartBy())
	assert.Equal(t, time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC), *d.StartBy())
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
	err := d.Stop(time.Now())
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
	assert.Equal(t, first.ID(), model.AttemptID(cmd.TaskID, cmd.Attempt))

	next := cmd
	next.Attempt++
	assert.NotEqual(t, first.ID(), model.NewDeployment(next, nil, time.Now()).ID(), "another attempt of the task")
	other := cmd
	other.TaskID = "11111111-2222-3333-4444-555555555555"
	assert.NotEqual(t, first.ID(), model.NewDeployment(other, nil, time.Now()).ID(), "another task")
}

// The record of an attempt a cancel names that execution-controller holds no
// record of is rebuilt as an attempt of the worker asked to stop: it holds its
// Job capacity until the worker answers, or until no pod of it can run, which
// its start-by time, the longest start timeout after the rebuild, bounds.
func TestAStoppingAttemptOfTheWorkerAwaitsTheWorkersAnswer(t *testing.T) {
	now := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	startBy := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	d := model.NewStoppingOnWorker(deployableCmd(), nil, "worker", now)

	assert.Equal(t, model.StatusTerminating, d.Status())
	assert.Equal(t, "worker", d.WorkerID())
	require.NotNil(t, d.StartBy())
	assert.Equal(t, startBy, *d.StartBy())
	require.NotNil(t, d.Facts().StopRequestedAt)
	assert.Equal(t, now, *d.Facts().StopRequestedAt)
	at, ok := d.NoPodRunsAfter(time.Hour)
	require.True(t, ok)
	assert.Equal(t, startBy.Add(time.Hour+workerprotocol.PodStopGrace), at)

	_, err := d.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingUnknownAttempt, Digest: "sha256:unknown"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(d.Facts()))
}

// No pod of an attempt of the worker can run once its start-by time (the
// latest the worker may create its Job), the Job's deadline (which its recipe
// gave it, counted from the Job's creation) and the pods' grace period have
// passed. An attempt with no start-by time, or no known deadline, has no such
// moment.
func TestNoPodOfAWorkerAttemptRunsPastItsWindow(t *testing.T) {
	startBy := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	cmd := deployableCmd()
	cmd.TimeoutSeconds = 3600
	d := model.NewDeployment(cmd, nil, startBy.Add(-15*time.Minute))
	require.NoError(t, d.Reserve())
	require.NoError(t, d.AssignToWorker("worker", startBy))

	at, ok := d.NoPodRunsAfter(75 * time.Minute)
	require.True(t, ok)
	assert.Equal(t, startBy.Add(75*time.Minute+workerprotocol.PodStopGrace), at)
	_, ok = d.NoPodRunsAfter(0)
	assert.False(t, ok, "no known deadline")
}

// An attempt asked to stop whose worker stayed offline past that moment ends
// stopped, noting since when the worker is offline.
func TestAStoppedAttemptOfAnOfflineWorkerEndsStoppedWithANote(t *testing.T) {
	d := assigned(t)
	err := d.Stop(time.Now())
	require.NoError(t, err)
	since := time.Date(2026, 12, 8, 10, 15, 0, 0, time.UTC)

	note, err := d.SettleStoppedWhileOffline(since, time.Now())
	require.NoError(t, err)

	assert.Equal(t, "worker offline since 2026-12-08T10:15:00Z", note)
	assert.Equal(t, model.OutcomeStopped, d.Outcome())
	assert.False(t, d.AwaitingResult())
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(d.Facts()))

	running := assigned(t)
	_, err = running.SettleStoppedWhileOffline(since, time.Now())
	assert.Error(t, err, "only an attempt asked to stop is settled so")
}

// The longest start timeout a rebuilt record assumes is the longest
// JOB_START_TIMEOUT_SECONDS execution-controller accepts, so no setting can
// give a Run a later start-by time than a rebuilt record allows for.
func TestTheLongestStartTimeoutIsTheLongestTheSettingAccepts(t *testing.T) {
	assert.Equal(t, pkgconfig.MaxJobStartTimeout, model.LongestStartTimeout)
}

// A Run the worker refused because it was not ready (not_ready: its policy
// file was missing or could not be read) ran no Job: the attempt fails
// worker_not_ready, an infrastructure failure run-controller retries, with
// the worker's text, or ends stopped when a stop was asked for.
func TestARunRefusedAsNotReadyFailsWorkerNotReady(t *testing.T) {
	text := "refused (not_ready): the worker is not ready: its policy file (ConfigMap continuo-worker-policy) is missing"
	off := assigned(t)
	_, err := off.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalNotReady,
		PlatformText: text, Digest: "sha256:not-ready"})
	require.NoError(t, err)
	v := model.Classify(off.Facts())
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonWorkerNotReady}, v)
	assert.Equal(t, pkgmodel.FailureClassInfra, v.Reason.Class())
	assert.Equal(t, text, off.Facts().Message)

	asked := assigned(t)
	err = asked.Stop(time.Now())
	require.NoError(t, err)
	_, err = asked.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalNotReady,
		Digest: "sha256:not-ready-stopped"})
	require.NoError(t, err)
	assert.Equal(t, model.Verdict{Stopped: true}, model.Classify(asked.Facts()))
}

// A recipe that breaks the customer's policy file (policy_refused) fails
// recipe_refused, an invalid failure no retry can fix, with the worker's text.
func TestARunRefusedByThePolicyFileFailsRecipeRefused(t *testing.T) {
	text := "refused (policy_refused): role warehouse may not go to registry.acme.com/tools"
	a := assigned(t)
	_, err := a.RecordExit(model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalPolicyRefused,
		PlatformText: text, Digest: "sha256:policy"})
	require.NoError(t, err)
	v := model.Classify(a.Facts())
	assert.Equal(t, model.Verdict{Reason: pkgmodel.FailureReasonRecipeRefused}, v)
	assert.Equal(t, pkgmodel.FailureClassInvalid, v.Reason.Class())
	assert.Equal(t, text, a.Facts().Message)
}
