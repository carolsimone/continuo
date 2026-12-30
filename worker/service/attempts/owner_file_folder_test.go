package attempts_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/foldercheck"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const gib = int64(1) << 30

// runFolderCheck runs the file folder check, of a 10 GiB limit, over folder
// until the test ends, and waits for its first measure. It measures once an
// hour unless asked.
func runFolderCheck(t *testing.T, folder *filefoldertest.Fake) *foldercheck.Service {
	t.Helper()
	check := foldercheck.New(foldercheck.Config{Limit: 10 * gib, Every: time.Hour}, folder, nil, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); check.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the file folder check did not stop once its context ended")
		}
	})
	measured(t, check)
	return check
}

// measured waits for the check to take a measure it signals.
func measured(t *testing.T, check *foldercheck.Service) {
	t.Helper()
	select {
	case <-check.Changed():
	case <-time.After(5 * time.Second):
		t.Fatal("the file folder was not measured")
	}
}

// While the worker's file folder holds 90% of its limit or more, the worker
// refuses every new Run as not_ready, naming the check file_folder and how
// full the folder is, and creates no Job; once the folder holds less than
// 75%, the next Run creates its Job.
func TestARunIsRefusedNotReadyWhileTheFileFolderIsFull(t *testing.T) {
	jobs := newFakeJobs()
	folder := filefoldertest.NewFake()
	folder.Put("logs/job-0/a-0/dbt-job.log", 9*gib+gib/2)
	check := runFolderCheck(t, folder)
	r := startWith(t, jobs, attempts.Config{}, attempts.WithFileFolderCheck(check))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check file_folder failed: the file folder holds 9.5 GiB of its 10 GiB limit (95%), most in logs; the worker takes new Runs again once it holds less than 75%",
		rec.PlatformText)
	assert.False(t, jobs.holds("job-1"), "no Job is created")
	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
	assert.Equal(t, "file_folder", events[1]["check"])

	folder.Put("logs/job-0/a-0/dbt-job.log", 8*gib)
	check.RunAgain()
	measured(t, check)
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	rec = r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal, "80% after a full folder still refuses")

	folder.Put("logs/job-0/a-0/dbt-job.log", 7*gib)
	check.RunAgain()
	measured(t, check)
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-3", "job-3")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "below 75% the Run is accepted")
	assert.Equal(t, uint64(3), m.Progress.AcceptedIntent)
	assert.True(t, jobs.holds("job-3"))
}

// A Run sent again for a Job the worker follows is answered as before while
// the file folder is full: the check decides whether a Job is created, never
// the fate of one the worker follows.
func TestARunSentAgainIsAnsweredAsBeforeWhileTheFileFolderIsFull(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	folder := filefoldertest.NewFake()
	folder.Put("outputs/a-0/target.tar", 10*gib)
	r := startWith(t, jobs, attempts.Config{}, attempts.WithFileFolderCheck(runFolderCheck(t, folder)))
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of a Job the worker follows is reported accepted")
	assert.Equal(t, uint64(1), m.Progress.AcceptedIntent)
	for _, e := range r.record.events() {
		assert.NotEqual(t, "recipe_refused", e["event"])
	}
}
