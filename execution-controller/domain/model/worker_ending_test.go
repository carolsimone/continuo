package model_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endingsTable is pkg/workerprotocol/testdata/endings.json: every Kubernetes
// ending the worker handles, its end of an attempt once its pod succeeded
// included, with the worker's word for each and what the attempt reports.
type endingsTable struct {
	Cases []endingsCase `json:"cases"`
}

type endingsCase struct {
	Name string `json:"name"`
	Job  struct {
		Present      bool   `json:"present"`
		Succeeded    bool   `json:"succeeded"`
		FailedReason string `json:"failed_reason"`
	} `json:"job"`
	Pods []struct {
		Phase   string           `json:"phase"`
		Reason  string           `json:"reason"`
		Message string           `json:"message"`
		Inits   []endingsCaseBox `json:"inits"`
		Main    endingsCaseBox   `json:"main"`
	} `json:"pods"`
	// AfterDeletion is the main container as Kubernetes shows it once the
	// worker deleted the Job of an attempt it ended itself.
	AfterDeletion   *endingsCaseBox `json:"after_deletion"`
	Ending          string          `json:"ending"`
	PlatformText    string          `json:"platform_text"`
	FailureReason   string          `json:"failure_reason"`
	Succeeded       bool            `json:"succeeded"`
	FailedContainer string          `json:"failed_container"`
	// Message is what the attempt reports when it fails; the table names it
	// for every case, empty for an attempt that succeeded.
	Message *string `json:"message"`
}

type endingsCaseBox struct {
	Name           string     `json:"name"`
	StartedAt      *time.Time `json:"started_at"`
	Terminated     bool       `json:"terminated"`
	ExitCode       int32      `json:"exit_code"`
	Reason         string     `json:"reason"`
	Message        string     `json:"message"`
	FinishedAt     *time.Time `json:"finished_at"`
	WaitingReason  string     `json:"waiting_reason"`
	WaitingMessage string     `json:"waiting_message"`
}

func readEndingsTable(t *testing.T) endingsTable {
	t.Helper()
	raw, err := os.ReadFile("../../../pkg/workerprotocol/testdata/endings.json")
	require.NoError(t, err)
	var table endingsTable
	require.NoError(t, json.Unmarshal(raw, &table))
	require.NotEmpty(t, table.Cases)
	return table
}

// record is the exit record the worker sends for c: its word, its text, and
// what each container of the pod showed, the main container as it shows once
// the worker deleted the Job of an attempt it ended itself.
func (c endingsCase) record() model.ExitRecord {
	r := model.ExitRecord{Ending: pkgmodel.WorkerEnding(c.Ending), PlatformText: c.PlatformText, JobSucceeded: c.Job.Succeeded}
	for _, p := range c.Pods {
		for _, i := range p.Inits {
			r.Containers = append(r.Containers, i.end(true))
		}
		main := p.Main
		if c.AfterDeletion != nil {
			main = *c.AfterDeletion
			main.Name = p.Main.Name
		}
		r.Containers = append(r.Containers, main.end(false))
	}
	return r
}

func (b endingsCaseBox) end(init bool) model.ContainerEnd {
	return model.ContainerEnd{Name: b.Name, Init: init, Terminated: b.Terminated, ExitCode: b.ExitCode,
		Reason: b.Reason, Message: b.Message, StartedAt: b.StartedAt, FinishedAt: b.FinishedAt}
}

// reportedMessage is the message an attempt that ended with the facts f
// reports when it fails: the facts' message, else the fallback message of its
// reason, as the worker's reports (workerreports.Service.settle) settle an
// attempt. An attempt that succeeded or was stopped reports none.
func reportedMessage(f model.AttemptFacts) string {
	v := model.Classify(f)
	if v.Succeeded || v.Stopped {
		return ""
	}
	merged, _ := f.Merge(model.AttemptFacts{Reason: v.Reason, Message: model.FallbackMessage(v.Reason)})
	return merged.Message
}

// For every Kubernetes ending the worker handles, the table names the failure
// reason and the message the attempt reports, and the worker's word, recorded
// on an attempt of a task whose timeout is one minute, gives them.
func TestTheWorkersWordGivesTheTablesFailureReasonAndMessage(t *testing.T) {
	table := readEndingsTable(t)
	for _, c := range table.Cases {
		t.Run(c.Name, func(t *testing.T) {
			require.NotNil(t, c.Message, "the table names the message of every case, empty for an attempt that succeeded")
			d := taskWithTimeout(t, 60)
			_, err := d.RecordExit(c.record())
			require.NoError(t, err)
			facts := d.Facts()
			got := model.Classify(facts)
			assert.Equal(t, model.Verdict{Succeeded: c.Succeeded, Reason: pkgmodel.FailureReason(c.FailureReason)}, got)
			assert.Equal(t, c.FailedContainer, facts.FailedContainer)
			assert.Equal(t, *c.Message, reportedMessage(facts), "the worker's record gives the message the table names")
		})
	}
}

// The endings no Kubernetes object shows give their reasons too: a Job the
// worker could not create, a name another attempt's Job holds, a recipe the
// worker refused, and a Job deleted under the worker's watch, which is the
// stop's doing once a stop was asked for.
func TestTheEndingsBeforeAJobGiveTheirReasons(t *testing.T) {
	for ending, want := range map[pkgmodel.WorkerEnding]pkgmodel.FailureReason{
		pkgmodel.WorkerEndingLaunchFailed: pkgmodel.FailureReasonCreateFailed,
		pkgmodel.WorkerEndingNameTaken:    pkgmodel.FailureReasonJobNameCollision,
		pkgmodel.WorkerEndingRefused:      pkgmodel.FailureReasonRecipeRefused,
		pkgmodel.WorkerEndingVanished:     pkgmodel.FailureReasonJobMissing,
	} {
		assert.Equal(t, want, model.Classify(model.ExitRecord{Ending: ending}.Facts(false)).Reason, ending)
	}
	stopped := model.ExitRecord{Ending: pkgmodel.WorkerEndingVanished}.Facts(true)
	assert.Empty(t, stopped.Reason, "a Job deleted after a stop was asked for is the stop's doing")
}

// An ending the worker decided outright, such as a start error, carries the
// worker's own sentence as the attempt's message, not what Kubernetes wrote on
// the container once the worker deleted the Job: a container that never
// started is shown terminated with ContainerStatusUnknown. Any other ending
// keeps the failed container's words.
func TestADecidedEndingCarriesTheWorkersSentenceAsItsMessage(t *testing.T) {
	sentence := `the image of container python-job names its user "continuo" by name, so Kubernetes cannot check that it is not root: ` +
		"name the user by number, a number other than 0, in the image (for example USER 1000)"
	gone := model.ContainerEnd{Name: "python-job", Terminated: true, ExitCode: 137, Reason: "ContainerStatusUnknown",
		Message: "The container could not be located when the pod was terminated"}
	f := model.ExitRecord{Ending: pkgmodel.WorkerEndingImageUser, PlatformText: sentence, Containers: []model.ContainerEnd{gone}}.Facts(false)
	assert.Equal(t, pkgmodel.FailureReasonImageUser, f.Reason)
	assert.Equal(t, sentence, f.Message)

	failed := model.ContainerEnd{Name: "python-job", Terminated: true, ExitCode: 1, Reason: "Error", Message: "boom"}
	f = model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, PlatformText: "Job has reached the specified backoff limit",
		Containers: []model.ContainerEnd{failed}}.Facts(false)
	assert.Equal(t, "Error: boom", f.Message, "an ending the worker did not decide keeps the container's words")
}

// Every word of the worker_ending vocabulary has a meaning in
// execution-controller.
func TestEveryWorkerEndingHasAMeaning(t *testing.T) {
	for _, e := range pkgmodel.WorkerEndings() {
		_, known := model.ReasonOfEnding(e)
		assert.True(t, known, e)
	}
	_, known := model.ReasonOfEnding("melted")
	assert.False(t, known)
}

// continuo-dbt names why it refused a seed's load on the dbt container's
// termination message: the record's facts carry that reason only for the main container that failed and only when no stop
// of the worker ended the attempt.
func TestARecordTakesTheReasonContinuoDbtNamesOnItsTerminationMessage(t *testing.T) {
	msg := "seed_full_refresh_kept_table: dbt kept the table of analytics.fx and only inserted its rows (INSERT)"
	rec := func(ending pkgmodel.WorkerEnding, init bool, exit int32) model.ExitRecord {
		return model.ExitRecord{Ending: ending, Containers: []model.ContainerEnd{
			{Name: "mask-setup", Init: true, Terminated: true},
			{Name: "dbt-job", Init: init, Terminated: true, ExitCode: exit, Reason: "Error", Message: msg}}}
	}
	f := rec(pkgmodel.WorkerEndingNone, false, 3).Facts(false)
	assert.Equal(t, pkgmodel.FailureReasonSeedFullRefreshKeptTable, f.Reason)
	assert.Equal(t, msg, f.Message)

	assert.Empty(t, rec(pkgmodel.WorkerEndingNone, false, 0).Facts(false).Reason, "a container that exited 0")
	assert.Empty(t, rec(pkgmodel.WorkerEndingStopped, false, 143).Facts(true).Reason, "an attempt the worker stopped")
	assert.Empty(t, model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Containers: []model.ContainerEnd{
		{Name: "dependents-check", Init: true, Terminated: true, ExitCode: 3, Message: msg},
		{Name: "dbt-job"}}}.Facts(false).Reason, "an init container never names one")
}

// The result block of an init container is read by the container's name.
func TestARecordGivesTheResultBlockOfAnInitContainer(t *testing.T) {
	rec := model.ExitRecord{ResultBlock: "main", Containers: []model.ContainerEnd{
		{Name: "dependents-check", Init: true, ResultBlock: "check"}, {Name: "dbt-job"}}}
	assert.Equal(t, "check", rec.InitResultBlock("dependents-check"))
	assert.Empty(t, rec.InitResultBlock("dbt-job"), "the main container's block is the record's")
	assert.Empty(t, rec.InitResultBlock("mask-setup"))
}

// The block that says why an attempt failed is the main container's, or that of
// the failed init container that kept it from starting. A dependents check's
// block is read by rules of its own (ReadDependentsCheck).
func TestARecordGivesTheResultBlockOfTheContainerThatFailed(t *testing.T) {
	stopped := func(name string) model.ExitRecord {
		return model.ExitRecord{Containers: []model.ContainerEnd{{Name: "mask-setup", Init: true, Terminated: true, ResultBlock: "setup"},
			{Name: name, Init: true, Terminated: true, ExitCode: 1, ResultBlock: "why"}, {Name: "dbt-job"}}}
	}
	assert.Equal(t, "why", stopped("dbt-empty-run").FailureBlock())
	assert.Empty(t, stopped(model.DependentsCheckContainer).FailureBlock())
	main := stopped("dbt-empty-run")
	main.Containers[1].ExitCode, main.ResultBlock = 0, "main"
	assert.Equal(t, "main", main.FailureBlock())
	main.ResultBlock = ""
	assert.Empty(t, main.FailureBlock(), "no container before the main one failed")
}

// The facts of a record hold the attempt's node telemetry: its moments, where
// its pod ran, and what the rest adds up to.
func TestARecordGivesTheAttemptsNodeTelemetry(t *testing.T) {
	created, placed := time.Date(2026, 12, 23, 9, 0, 0, 380_000_000, time.UTC), time.Date(2026, 12, 23, 9, 0, 0, 904_000_000, time.UTC)
	seen := workerconn.Telemetry{JobCreatedAt: &created, PodHasMachineAt: &placed, PodName: "job-1-x7k2m", MachineName: "machine-1"}

	numbers := &pkgmodel.NodeTelemetry{MemoryPeakBytes: new(int64(268435456))}

	facts := model.ExitRecord{Ending: pkgmodel.WorkerEndingVanished, Telemetry: seen, NodeTelemetry: numbers}.Facts(false)

	assert.Equal(t, seen, facts.Telemetry)
	assert.Equal(t, numbers, facts.NodeTelemetry)
}

// The parse cache the worker staged is recorded hydrated, and one it did not
// stage degraded, with why.
func TestARecordTellsWhetherTheParseCacheWasStaged(t *testing.T) {
	for name, c := range map[string]struct {
		files          []model.FileEnd
		state, because string
	}{
		"staged": {files: []model.FileEnd{{File: model.ParseCacheInput, State: pkgmodel.WorkerFileStateStaged}}, state: "hydrated"},
		"absent": {files: []model.FileEnd{{File: model.ParseCacheInput, State: pkgmodel.WorkerFileStateAbsent}},
			state: "degraded", because: "no parse cache is stored for this image"},
		"failed": {files: []model.FileEnd{{File: model.ParseCacheInput, State: pkgmodel.WorkerFileStateFailed, Detail: "the worker answered 503"}},
			state: "degraded", because: "the worker answered 503"},
		"another file": {files: []model.FileEnd{{File: "overlay", State: pkgmodel.WorkerFileStateStaged}}},
		"no file":      {},
	} {
		t.Run(name, func(t *testing.T) {
			f := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Files: c.files}.Facts(false)
			assert.Equal(t, c.state, f.ParseCache)
			assert.Equal(t, c.because, f.ParseCacheReason)
		})
	}
}

// stagedOut is a record whose every container succeeded, the worker's
// stage-out step last, with files.
func stagedOut(files ...model.FileEnd) model.ExitRecord {
	at := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	return model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, JobSucceeded: true, Files: files, Containers: []model.ContainerEnd{
		{Name: "compile-extras", Init: true, Terminated: true, StartedAt: &at, FinishedAt: &at},
		{Name: "stage-out", Terminated: true, StartedAt: &at, FinishedAt: &at},
	}}
}

// An output the worker did not store fails the attempt, though every
// container succeeded: the worker's stage-out step is the container that
// failed, and the message names each output and why it is missing.
func TestAnOutputThatWasNotStoredFailsTheAttemptAtTheStageOutStep(t *testing.T) {
	f := stagedOut(
		model.FileEnd{File: model.ManifestOutput, Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://b/m.json"},
		model.FileEnd{File: model.CompiledCodeOutput, Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "storing it took longer than 2m0s"},
	).Facts(false)

	assert.Equal(t, "stage-out", f.FailedContainer)
	assert.Equal(t, "the output compiled-code was not stored: storing it took longer than 2m0s", f.Message)
	verdict := model.Classify(f)
	assert.False(t, verdict.Succeeded)
	assert.Equal(t, pkgmodel.FailureReasonExitCode, verdict.Reason)

	stored := stagedOut(model.FileEnd{File: model.ManifestOutput, Output: true, State: pkgmodel.WorkerFileStateStored}).Facts(false)
	assert.Empty(t, stored.FailedContainer)
	assert.True(t, model.Classify(stored).Succeeded, "every output stored")
}

// A container that failed before the stage-out step stays the one that
// failed: the outputs it never wrote are missing because of it.
func TestAFailedContainerWinsOverTheOutputsItLeftMissing(t *testing.T) {
	at := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Containers: []model.ContainerEnd{
		{Name: "compile", Init: true, Terminated: true, ExitCode: 2, Message: "Compilation Error", StartedAt: &at, FinishedAt: &at},
		{Name: "stage-out"},
	}, Files: []model.FileEnd{{File: model.ManifestOutput, Output: true, State: pkgmodel.WorkerFileStateMissing,
		Detail: "the stage-out step did not run: the recipe's containers did not all succeed"}}}

	f := rec.Facts(false)

	assert.Equal(t, "compile", f.FailedContainer)
	assert.Equal(t, "Compilation Error", f.Message)
}

// A validation whose node file is not stored never runs: the worker's
// stage-in step fails, and the message says the release must be submitted
// again, as the node's compiled SQL is stored by its project's compile Job.
// Another required input that was not staged is named with why.
func TestARequiredInputThatWasNotStagedSaysWhy(t *testing.T) {
	at := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	stageIn := model.ContainerEnd{Name: "stage-in", Init: true, Terminated: true, ExitCode: 1, StartedAt: &at, FinishedAt: &at}
	missing := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Containers: []model.ContainerEnd{stageIn, {Name: "dbt-job"}},
		Files: []model.FileEnd{{File: model.CandidateInput, State: pkgmodel.WorkerFileStateAbsent}}}

	f := missing.Facts(false)

	assert.Equal(t, "stage-in", f.FailedContainer)
	assert.Equal(t, "candidate_object_missing: the node's compiled SQL or validation spec is not stored where its release "+
		"says; a dbt node's compiled SQL is stored by its project's compile Job, so release the project again", f.Message)

	failed := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Containers: []model.ContainerEnd{stageIn, {Name: "dbt-job"}},
		Files: []model.FileEnd{{File: model.OverlayInput, State: pkgmodel.WorkerFileStateFailed, Detail: "the worker answered 503"}}}
	assert.Equal(t, "the input overlay was not staged: the worker answered 503", failed.Facts(false).Message)
}

// A required input the worker refused because it does not match its stamp
// fails the attempt recipe_refused, invalid, which trying again cannot fix:
// the record's own sentence, naming the rule and the stamp, is the message.
// Its Job ran its stage-in step, which failed, and that changes nothing.
func TestAnInputRefusedForItsStampFailsTheAttemptRecipeRefused(t *testing.T) {
	at := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	stageIn := model.ContainerEnd{Name: "stage-in", Init: true, Terminated: true, ExitCode: 1, StartedAt: &at, FinishedAt: &at}
	text := "refused (stamp_mismatch): the input candidate must match the stamp of release rel-42, path sales/compiled/model.sales.fct_orders.sql, " +
		"and it does not match the stamp kept beside it"
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalStampMismatch, PlatformText: text,
		Containers: []model.ContainerEnd{stageIn, {Name: "dbt-job"}},
		Files:      []model.FileEnd{{File: model.CandidateInput, State: pkgmodel.WorkerFileStateRefused, Detail: "it does not match"}}}

	f := rec.Facts(false)
	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, f.Reason)
	assert.Equal(t, pkgmodel.FailureClassInvalid, f.Class(), "trying again cannot fix it")
	assert.Equal(t, text, f.Message)
	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, model.Classify(f).Reason)

	folder := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalFolderRefused,
		PlatformText: "refused (folder_refused): container prep writes the folder work, which container dbt-job reads with the role warehouse"}
	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, folder.Facts(false).Reason)
}

// An optional parse cache the worker left out because it does not match its
// stamp makes the attempt degraded, saying why: dbt parsed the project in full.
func TestAParseCacheRefusedForItsStampIsDegraded(t *testing.T) {
	rec := model.ExitRecord{Ending: pkgmodel.WorkerEndingNone, Files: []model.FileEnd{{File: model.ParseCacheInput,
		State: pkgmodel.WorkerFileStateRefused, Detail: "the input parse-cache must match the stamp of path sales/parse-cache/sha256-4be1/partial_parse.msgpack, " +
			"and it does not match the stamp kept beside it"}}}
	f := rec.Facts(false)
	assert.Equal(t, model.ParseCacheDegraded, f.ParseCache)
	assert.Contains(t, f.ParseCacheReason, "does not match the stamp")
}

// A Run refused because its node asks for more than the maximum Job size fails
// the attempt recipe_refused, invalid, so its task is never tried again: only
// the team, or an admin, can change what the refusal says.
func TestARunOverTheMaximumJobSizeFailsTheAttemptForGood(t *testing.T) {
	text := "refused (job_size_over_maximum): the node asks for 32Gi of memory, the maximum for project ml is 8Gi; an admin can raise it (worker.maxJobSize)"
	f := model.ExitRecord{Ending: pkgmodel.WorkerEndingRefused, Refusal: pkgmodel.WorkerRefusalJobSizeOverMaximum, PlatformText: text}.Facts(false)

	assert.Equal(t, pkgmodel.FailureReasonRecipeRefused, f.Reason)
	assert.Equal(t, pkgmodel.FailureClassInvalid, f.Class(), "trying again cannot fix it")
	assert.Equal(t, text, f.Message)
}
