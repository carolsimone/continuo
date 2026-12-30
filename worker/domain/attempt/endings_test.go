package attempt_test

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endingsTable is pkg/workerprotocol/testdata/endings.json: every Kubernetes
// ending execution-controller's own watch handles, and the worker's end of an
// attempt once its pod succeeded, with the worker's word for each.
type endingsTable struct {
	MachineTimeoutSeconds uint32 `json:"machine_timeout_seconds"`
	StartTimeoutSeconds   uint32 `json:"start_timeout_seconds"`
	DeadlineSeconds       uint32 `json:"deadline_seconds"`
	// Project and SizeGroup are what the size of each case's Job was looked up
	// by.
	Project   string `json:"project"`
	SizeGroup string `json:"size_group"`
	Cases     []struct {
		Name string `json:"name"`
		// AtMaximum is true for a Job whose memory limit is its project's maximum
		// Job size.
		AtMaximum bool `json:"at_maximum"`
		Job       struct {
			Present      bool   `json:"present"`
			Succeeded    bool   `json:"succeeded"`
			FailedReason string `json:"failed_reason"`
		} `json:"job"`
		Pods []struct {
			Phase           string `json:"phase"`
			Reason          string `json:"reason"`
			Message         string `json:"message"`
			NoMachineReason string `json:"no_machine_reason"`
			// GotMachineAfterSeconds is how long after the Job's creation the
			// pod got its machine; nil for a pod that has none.
			GotMachineAfterSeconds *int  `json:"got_machine_after_seconds"`
			Inits                  []box `json:"inits"`
			Main                   box   `json:"main"`
		} `json:"pods"`
		// AfterDeletion is the main container as Kubernetes shows it once the
		// worker deleted the Job of an attempt it ended itself.
		AfterDeletion *box `json:"after_deletion"`
		// WaitedSeconds is how long after the Job's creation the worker judges
		// an attempt that has not started; 0 for every other case.
		WaitedSeconds int    `json:"waited_seconds"`
		Ending        string `json:"ending"`
		PlatformText  string `json:"platform_text"`
	} `json:"cases"`
}

type box struct {
	Name           string     `json:"name"`
	StartedAt      *time.Time `json:"started_at"`
	Terminated     bool       `json:"terminated"`
	ExitCode       int32      `json:"exit_code"`
	Reason         string     `json:"reason"`
	Message        string     `json:"message"`
	FinishedAt     *time.Time `json:"finished_at"`
	WaitingReason  string     `json:"waiting_reason"`
	WaitingMessage string     `json:"waiting_message"`
	MemoryLimit    string     `json:"memory_limit"`
}

func (b box) container() attempt.Container {
	return attempt.Container{Name: b.Name, StartedAt: b.StartedAt, Terminated: b.Terminated, ExitCode: b.ExitCode,
		Reason: b.Reason, Message: b.Message, FinishedAt: b.FinishedAt, WaitingReason: b.WaitingReason, WaitingMessage: b.WaitingMessage,
		MemoryLimit: b.MemoryLimit}
}

func readTable(t *testing.T) endingsTable {
	t.Helper()
	raw, err := os.ReadFile("../../../pkg/workerprotocol/testdata/endings.json")
	require.NoError(t, err)
	var table endingsTable
	require.NoError(t, json.Unmarshal(raw, &table))
	require.NotEmpty(t, table.Cases)
	return table
}

// For every Kubernetes ending execution-controller's own watch handles, the
// worker describes it by the table's word and text: while the pod waits, a
// start error, the machine timeout or the start timeout ends the attempt; once
// it ended, what its
// pods show, the pod's own message being the text; a Job that is gone with no
// pod message has the worker's own sentence, and so has a container killed at its
// memory limit; any other ending whose pod says nothing has no text. An attempt the worker ended itself keeps that judgement
// once it deleted the Job and the pod shows its container unknown.
func TestTheWorkerDescribesEveryEndingByItsWord(t *testing.T) {
	table := readTable(t)
	key := jobsize.Key{Project: table.Project, Group: pkgmodel.SizeGroup(table.SizeGroup)}
	limits := attempt.LimitsOf(recipe.Job{MachineTimeoutSeconds: table.MachineTimeoutSeconds, StartTimeoutSeconds: table.StartTimeoutSeconds,
		DeadlineSeconds: table.DeadlineSeconds})
	created := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	for _, c := range table.Cases {
		t.Run(c.Name, func(t *testing.T) {
			key := key
			key.AtMaximum = c.AtMaximum
			o := attempt.Observation{JobPresent: c.Job.Present, JobSucceeded: c.Job.Succeeded,
				JobFailed: c.Job.FailedReason != "", JobFailureReason: c.Job.FailedReason}
			var reached attempt.Reached
			for _, p := range c.Pods {
				pod := attempt.Pod{Phase: p.Phase, Reason: p.Reason, Message: p.Message, NoMachineReason: p.NoMachineReason, Main: p.Main.container()}
				if after := p.GotMachineAfterSeconds; after != nil {
					reached = attempt.Reached{HasMachine: true, MachineAt: created.Add(time.Duration(*after) * time.Second)}
				}
				for _, i := range p.Inits {
					pod.Inits = append(pod.Inits, i.container())
				}
				o.Pods = append(o.Pods, pod)
			}

			var ending pkgmodel.WorkerEnding
			var text string
			judgedByWorker := false
			if word, msg, ok := o.StartError(); ok {
				ending, text, judgedByWorker = word, msg, true
			} else if c.WaitedSeconds > 0 {
				now := created.Add(time.Duration(c.WaitedSeconds) * time.Second)
				_, early := limits.Passed(o, reached, created, now.Add(-time.Second), time.Minute)
				require.False(t, early, "a second earlier no limit passed")
				judged, passed := limits.Passed(o, reached, created, now, time.Minute)
				require.True(t, passed, "a limit passed")
				ending, text, judgedByWorker = judged.Ending, judged.Text, true
			} else {
				require.True(t, o.Ended(), "the attempt ended")
				ending, text = o.Ending(nil, key)
			}
			assert.Equal(t, pkgmodel.WorkerEnding(c.Ending), ending)
			assert.Equal(t, c.PlatformText, text)

			if judgedByWorker && c.AfterDeletion != nil {
				deleted := o
				deleted.JobDeleting = true
				deleted.Pods = nil
				for _, p := range o.Pods {
					name := p.Main.Name
					p.Main = c.AfterDeletion.container()
					p.Main.Name = name
					deleted.Pods = append(deleted.Pods, p)
				}
				stands, standsText := deleted.Ending(&attempt.Judged{Ending: ending, Text: text}, key)
				assert.Equal(t, ending, stands, "the worker's judgement stands over what the deleted pod shows")
				assert.Equal(t, text, standsText)
			}
		})
	}
}

// What the worker judged when it ended an attempt itself stands over what
// the pods show once they are gone.
func TestAnEndingTheWorkerJudgedStands(t *testing.T) {
	o := attempt.Observation{JobPresent: true, JobDeleting: true}
	ending, text := o.Ending(&attempt.Judged{Ending: pkgmodel.WorkerEndingImagePullFailed, Text: "ErrImagePull: denied"}, jobsize.Key{})
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, ending)
	assert.Equal(t, "ErrImagePull: denied", text)
}

// A Job someone else deleted, with nothing seen of how it ended, vanished.
func TestAJobDeletedByOthersVanished(t *testing.T) {
	ending, _ := attempt.Observation{}.Ending(nil, jobsize.Key{})
	assert.Equal(t, pkgmodel.WorkerEndingVanished, ending)
}

// The text a judgement is noted with stays within the platform text's budget,
// and a judgement within it is noted as it is.
func TestAJudgedTextStaysWithinThePlatformTextBudget(t *testing.T) {
	short := attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: "asked to stop"}
	assert.Equal(t, short, short.Bounded())

	long := attempt.Judged{Ending: pkgmodel.WorkerEndingImagePullFailed, Text: strings.Repeat("\"", attempt.MaxPlatformTextBytes)}
	bounded := long.Bounded()
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, bounded.Ending)
	assert.LessOrEqual(t, attempt.TextCost(bounded.Text), attempt.MaxPlatformTextBytes)
	assert.NotEmpty(t, bounded.Text, "its start is kept")
}

// A pod whose recipe's containers all succeeded and whose stage-out step, one of
// continuo's own, was killed at its memory limit ended with the step's own word and
// sentence.
func TestAStageOutStepKilledAtItsMemoryLimitEndsWithTheStepsWord(t *testing.T) {
	o := attempt.Observation{JobPresent: true, JobFailed: true, Pods: []attempt.Pod{{Phase: attempt.PhaseFailed,
		Main:     attempt.Container{Name: "compile", Terminated: true},
		StageOut: &attempt.Container{Name: "stage-out", Terminated: true, ExitCode: 137, Reason: "OOMKilled", MemoryLimit: "256Mi"}}}}
	ending, text := o.Ending(nil, jobsize.Key{Project: "sales", Group: pkgmodel.SizeGroupCompile})
	assert.Equal(t, pkgmodel.WorkerEndingStepOutOfMemory, ending)
	assert.Equal(t, "the stage-out step of the compile Job of project sales was killed at its memory limit of 256Mi, which is fixed", text)
}
