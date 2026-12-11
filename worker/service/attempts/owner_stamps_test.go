package attempts_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/recipe"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withPrep is the Run in, its dbt container reading the folder work with the
// warehouse Secret, which a container without a Secret writes first.
func withPrep(in protocol.Intent) protocol.Intent {
	r := &in.Run.Recipe
	r.Scratch = []string{"work"}
	r.Containers[0].Secrets = []string{"continuo-warehouse"}
	r.Containers[0].Mounts = []recipe.Mount{{Scratch: "work", Path: "/work", ReadOnly: true}}
	prep := recipe.Container{Name: "prep", Init: true, Image: "ghcr.io/carolsimone/continuo-s3-sidecar@sha256:5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1", Profile: recipe.ProfileNonroot,
		Mounts: []recipe.Mount{{Scratch: "work", Path: "/work"}}}
	r.Containers = append([]recipe.Container{prep}, r.Containers...)
	return in
}

// A Run in which a container without a Secret writes the folder the dbt
// container reads with the warehouse Secret is refused with folder_refused,
// creating no Job; the same Run in a Job that runs a fix's code is accepted.
// Each refusal is counted by its rule.
func TestARunThatBreaksTheFolderRuleIsRefusedWithNoJob(t *testing.T) {
	reg := pkgmetrics.New("worker")
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithRefusals(workermetrics.New(reg)))
	require.NoError(t, r.owner.Take(context.Background(), withPrep(run(1, "a-1", "job-1"))))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalFolderRefused, rec.Refusal)
	assert.Equal(t, "refused (folder_refused): container prep writes the folder work, which container dbt-job reads with the Secret continuo-warehouse",
		rec.PlatformText)
	r.jobs.mu.Lock()
	assert.Empty(t, r.jobs.jobs, "no Job is created")
	r.jobs.mu.Unlock()
	assert.Contains(t, scrape(reg), `continuo_worker_refusals_total{component="worker",rule="folder_refused"} 1`+"\n")

	fix := withPrep(run(2, "a-2", "job-2"))
	fix.Run.Recipe.Job.Fix = true
	require.NoError(t, r.owner.Take(context.Background(), fix))
	m := r.next(t)
	require.NotNil(t, m.Progress, "a Job that runs a fix's code runs code no person has reviewed by design")
	assert.Equal(t, uint64(2), m.Progress.AcceptedIntent)
}

// withInput is the Run in with one input, read by its dbt container with the
// warehouse Secret.
func withInput(in protocol.Intent, id string, optional bool) protocol.Intent {
	r := &in.Run.Recipe
	r.Scratch = []string{"files"}
	r.Containers[0].Secrets = []string{"continuo-warehouse"}
	r.Containers[0].Mounts = []recipe.Mount{{Scratch: "files", Path: "/files"}}
	r.Inputs = []recipe.File{{ID: id, Scratch: "files", Name: id + ".bin", Optional: optional,
		StampName: recipe.StampName{Release: "rel-42", Path: "sales/" + id}}}
	return in
}

const notMatched = "the input candidate must match the stamp of release rel-42, path sales/candidate, and it does not match the stamp kept beside it"

// A required input the worker refused because it does not match its stamp
// refuses the attempt: its record says refused with stamp_mismatch, quoting
// the stage-in step's reason, even though its Job started. An optional one is
// left out, and the attempt's own exit decides it.
func TestAnInputRefusedForItsStampRefusesTheAttemptOnlyWhenItIsRequired(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), withInput(run(1, "a-1", "job-1"), "candidate", false)))
	r.next(t)
	refusedLine := attempt.FileEnd{File: "candidate", State: pkgmodel.WorkerFileStateRefused, Detail: notMatched}
	r.jobs.setInitLog("job-1", recipe.StageInContainer, attempt.StageLine(refusedLine))
	r.jobs.set("job-1", endedAfterInit(recipe.StageInContainer, 1), "")
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalStampMismatch, rec.Refusal)
	assert.Equal(t, "refused (stamp_mismatch): "+notMatched, rec.PlatformText)
	assert.Equal(t, []attempt.FileEnd{refusedLine}, rec.Files)
	var refusedEvents []map[string]any
	for _, e := range r.record.events() {
		if e["event"] == "recipe_refused" {
			refusedEvents = append(refusedEvents, e)
		}
	}
	require.Len(t, refusedEvents, 1, "the local record has the refusal")
	assert.Equal(t, map[string]any{"rule": "stamp_mismatch", "attempt": "a-1", "job_name": "job-1"},
		pick(refusedEvents[0], "rule", "attempt", "job_name"))

	require.NoError(t, r.owner.Take(context.Background(), withInput(run(2, "a-2", "job-2"), "parse-cache", true)))
	r.next(t)
	leftOut := attempt.FileEnd{File: "parse-cache", State: pkgmodel.WorkerFileStateRefused, Detail: "no stamp is kept beside it"}
	r.jobs.setInitLog("job-2", recipe.StageInContainer, attempt.StageLine(leftOut))
	r.jobs.set("job-2", endedAfterInit(recipe.StageInContainer, 0), "done")
	rec = r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending, "an optional input left out leaves the ending to the exit code")
	assert.Empty(t, rec.Refusal)
	assert.Equal(t, []attempt.FileEnd{leftOut}, rec.Files)
}

// A worker that restarts before the attempt ended still knows, from the Job's
// note of its inputs, that the refused input was required.
func TestARestartedWorkerStillRefusesAnAttemptWhoseRequiredInputItRefused(t *testing.T) {
	jobs := newFakeJobs()
	first := start(t, jobs)
	require.NoError(t, first.owner.Take(context.Background(), withInput(run(1, "a-1", "job-1"), "candidate", false)))
	first.next(t)

	restarted := start(t, jobs)
	refusedLine := attempt.FileEnd{File: "candidate", State: pkgmodel.WorkerFileStateRefused, Detail: notMatched}
	jobs.setInitLog("job-1", recipe.StageInContainer, attempt.StageLine(refusedLine))
	jobs.set("job-1", endedAfterInit(recipe.StageInContainer, 1), "")
	deadline := time.After(5 * time.Second)
	for {
		select {
		case m := <-restarted.owner.Out():
			if m.Exit == nil {
				continue
			}
			assert.Equal(t, pkgmodel.WorkerRefusalStampMismatch, m.Exit.Refusal)
			return
		case <-deadline:
			t.Fatal("the restarted worker sent no exit record")
		}
	}
}

func scrape(reg *pkgmetrics.Registry) string {
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	return strings.TrimSpace(rec.Body.String()) + "\n"
}

// An attempt refused for its stamp whose record could not be sealed at first
// is finished again, and the local record still has one refusal of it.
func TestAStampRefusalSealedOnASecondTryHasOneLineInTheLocalRecord(t *testing.T) {
	jobs := newFakeJobs()
	jobs.sealFailures = 1
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), withInput(run(1, "a-1", "job-1"), "candidate", false)))
	r.next(t)
	r.jobs.setInitLog("job-1", recipe.StageInContainer, attempt.StageLine(
		attempt.FileEnd{File: "candidate", State: pkgmodel.WorkerFileStateRefused, Detail: notMatched}))
	r.jobs.set("job-1", endedAfterInit(recipe.StageInContainer, 1), "")
	assert.Equal(t, pkgmodel.WorkerRefusalStampMismatch, r.nextExit(t).Refusal)

	refusals := 0
	for _, e := range r.record.events() {
		if e["event"] == "recipe_refused" {
			refusals++
		}
	}
	assert.Equal(t, 1, refusals)
}
