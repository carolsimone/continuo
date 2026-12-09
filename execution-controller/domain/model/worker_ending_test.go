package model_test

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endingsTable is pkg/workerprotocol/testdata/endings.json: every Kubernetes
// ending execution-controller's own Job watch handles, with the worker's word for it.
type endingsTable struct {
	StartTimeoutSeconds int           `json:"start_timeout_seconds"`
	Cases               []endingsCase `json:"cases"`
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
	StartTimeoutPassed bool   `json:"start_timeout_passed"`
	Ending             string `json:"ending"`
	PlatformText       string `json:"platform_text"`
	FailureReason      string `json:"failure_reason"`
	Succeeded          bool   `json:"succeeded"`
	FailedContainer    string `json:"failed_container"`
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

// observation is what execution-controller's own Job watch would have seen of c.
func (c endingsCase) observation() model.JobObservation {
	obs := model.JobObservation{JobPresent: c.Job.Present, JobSucceeded: c.Job.Succeeded,
		JobFailed: c.Job.FailedReason != "", JobFailureReason: c.Job.FailedReason}
	for _, p := range c.Pods {
		po := model.PodObservation{Phase: model.PodPhase(p.Phase), Reason: p.Reason, Message: p.Message, Main: p.Main.observation()}
		for _, i := range p.Inits {
			po.Inits = append(po.Inits, i.observation())
		}
		obs.Pods = append(obs.Pods, po)
	}
	return obs
}

func (b endingsCaseBox) observation() model.ContainerObservation {
	return model.ContainerObservation{Name: b.Name, StartedAt: b.StartedAt, Terminated: b.Terminated, ExitCode: b.ExitCode,
		TerminatedReason: b.Reason, TerminatedMessage: b.Message, FinishedAt: b.FinishedAt,
		WaitingReason: b.WaitingReason, WaitingMessage: b.WaitingMessage}
}

// record is the exit record the worker sends for c: its word, its text, and
// what each container of the pod showed.
func (c endingsCase) record() model.ExitRecord {
	r := model.ExitRecord{Ending: pkgmodel.WorkerEnding(c.Ending), PlatformText: c.PlatformText, JobSucceeded: c.Job.Succeeded}
	for _, p := range c.Pods {
		for _, i := range p.Inits {
			r.Containers = append(r.Containers, i.end(true))
		}
		r.Containers = append(r.Containers, p.Main.end(false))
	}
	return r
}

func (b endingsCaseBox) end(init bool) model.ContainerEnd {
	return model.ContainerEnd{Name: b.Name, Init: init, Terminated: b.Terminated, ExitCode: b.ExitCode,
		Reason: b.Reason, Message: b.Message, StartedAt: b.StartedAt, FinishedAt: b.FinishedAt}
}

// watchVerdict is how execution-controller's own Job watch decides c: a start error or the
// start timeout ends the attempt while it waits, any other ending is
// classified from what was seen.
func watchVerdict(c endingsCase, timeout time.Duration) (model.Verdict, string) {
	obs := c.observation()
	if reason, msg, ok := obs.StartError(); ok {
		return model.Verdict{Reason: reason}, msg
	}
	if c.StartTimeoutPassed && !obs.Started() {
		return model.Verdict{Reason: pkgmodel.FailureReasonStartTimeout}, obs.StartTimeoutMessage(timeout)
	}
	f := obs.Facts(time.Now())
	return model.Classify(f), f.Message
}

// For every Kubernetes ending execution-controller's own Job watch handles, the worker's word, read
// by execution-controller, gives that watch's failure reason and message.
func TestTheWorkersWordGivesTheWatchsFailureReason(t *testing.T) {
	table := readEndingsTable(t)
	timeout := time.Duration(table.StartTimeoutSeconds) * time.Second
	for _, c := range table.Cases {
		t.Run(c.Name, func(t *testing.T) {
			watched, watchedMessage := watchVerdict(c, timeout)
			require.Equal(t, c.Succeeded, watched.Succeeded, "the table matches the watch")
			require.Equal(t, pkgmodel.FailureReason(c.FailureReason), watched.Reason, "the table matches the watch")

			facts := c.record().Facts(false)
			got := model.Classify(facts)
			assert.Equal(t, watched, got)
			assert.Equal(t, c.FailedContainer, facts.FailedContainer)
			if c.PlatformText != "" {
				assert.Equal(t, watchedMessage, facts.Message, "the attempt reports the watch's message")
			}
		})
	}
}

// The endings no Kubernetes object shows give the watch's reasons too: a Job the
// worker could not create, a name another attempt's Job holds, a recipe the
// worker refused, and a Job deleted under the worker's watch, which is the
// stop's doing once a stop was asked for.
func TestTheEndingsBeforeAJobGiveTheWatchsReasons(t *testing.T) {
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
// termination message: the record's facts carry that reason, as the Job
// watch's do, only for the main container that failed and only when no stop
// of the worker ended the attempt.
func TestARecordTakesTheReasonContinuoDbtNamesOnItsTerminationMessage(t *testing.T) {
	msg := "seed_full_refresh_kept_table: dbt kept the table of analytics.fx and only inserted its rows (INSERT)"
	rec := func(ending pkgmodel.WorkerEnding, init bool, exit int32) model.ExitRecord {
		return model.ExitRecord{Ending: ending, Containers: []model.ContainerEnd{
			{Name: "continuo-dbt-setup", Init: true, Terminated: true},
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
	assert.Empty(t, rec.InitResultBlock("continuo-dbt-setup"))
}

// The parse cache the worker staged, or why it did not, is recorded as the
// parse-cache init container's report was: hydrated, or degraded with why.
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
