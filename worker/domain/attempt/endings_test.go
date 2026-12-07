package attempt_test

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endingsTable is pkg/workerprotocol/testdata/endings.json: every Kubernetes
// ending execution-controller's own watch handles, with the worker's word
// for it.
type endingsTable struct {
	StartTimeoutSeconds int `json:"start_timeout_seconds"`
	Cases               []struct {
		Name string `json:"name"`
		Job  struct {
			Present      bool   `json:"present"`
			Succeeded    bool   `json:"succeeded"`
			FailedReason string `json:"failed_reason"`
		} `json:"job"`
		Pods []struct {
			Phase   string `json:"phase"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
			Inits   []box  `json:"inits"`
			Main    box    `json:"main"`
		} `json:"pods"`
		StartTimeoutPassed bool   `json:"start_timeout_passed"`
		Ending             string `json:"ending"`
		PlatformText       string `json:"platform_text"`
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
}

func (b box) container() attempt.Container {
	return attempt.Container{Name: b.Name, StartedAt: b.StartedAt, Terminated: b.Terminated, ExitCode: b.ExitCode,
		Reason: b.Reason, Message: b.Message, FinishedAt: b.FinishedAt, WaitingReason: b.WaitingReason, WaitingMessage: b.WaitingMessage}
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
// start error or the start timeout ends the attempt; once it ended, what its
// pods show.
func TestTheWorkerDescribesEveryEndingByItsWord(t *testing.T) {
	table := readTable(t)
	timeout := time.Duration(table.StartTimeoutSeconds) * time.Second
	for _, c := range table.Cases {
		t.Run(c.Name, func(t *testing.T) {
			o := attempt.Observation{JobPresent: c.Job.Present, JobSucceeded: c.Job.Succeeded,
				JobFailed: c.Job.FailedReason != "", JobFailureReason: c.Job.FailedReason}
			for _, p := range c.Pods {
				pod := attempt.Pod{Phase: p.Phase, Reason: p.Reason, Message: p.Message, Main: p.Main.container()}
				for _, i := range p.Inits {
					pod.Inits = append(pod.Inits, i.container())
				}
				o.Pods = append(o.Pods, pod)
			}

			var ending pkgmodel.WorkerEnding
			var text string
			if word, msg, ok := o.StartError(); ok {
				ending, text = word, msg
			} else if c.StartTimeoutPassed && !o.Started() {
				ending, text = pkgmodel.WorkerEndingStartTimeout, o.StartTimeoutText(timeout)
			} else {
				require.True(t, o.Ended(), "the attempt ended")
				ending, text = o.Ending(nil)
			}
			assert.Equal(t, pkgmodel.WorkerEnding(c.Ending), ending)
			if c.PlatformText != "" {
				assert.Equal(t, c.PlatformText, text)
			}
		})
	}
}

// What the worker judged when it ended an attempt itself stands over what
// the pods show once they are gone.
func TestAnEndingTheWorkerJudgedStands(t *testing.T) {
	o := attempt.Observation{JobPresent: true, JobDeleting: true}
	ending, text := o.Ending(&attempt.Judged{Ending: pkgmodel.WorkerEndingImagePullFailed, Text: "ErrImagePull: denied"})
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, ending)
	assert.Equal(t, "ErrImagePull: denied", text)
}

// A Job someone else deleted, with nothing seen of how it ended, vanished.
func TestAJobDeletedByOthersVanished(t *testing.T) {
	ending, _ := attempt.Observation{}.Ending(nil)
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
