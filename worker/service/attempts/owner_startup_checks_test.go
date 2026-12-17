package attempts_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports/accesstest"
	"github.com/carolsimone/continuo/worker/service/ports/checkjobstest"
	"github.com/carolsimone/continuo/worker/service/ports/identitytest"
	"github.com/carolsimone/continuo/worker/service/startupchecks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var checkObjects = checks.Objects{IdentitySecret: "worker-identity", RegistrationSecret: "worker-registration", PolicyConfigMap: "continuo-worker-policy",
	SettingsConfigMap: "continuo-worker-settings"}

// startUpChecks returns the worker's start-up checks over fakes, whose check
// Jobs answer as jobs says; they start running at once, until the test ends.
func startUpChecks(t *testing.T, jobs *checkjobstest.Fake, retry time.Duration) *startupchecks.Service {
	t.Helper()
	s := startupchecks.New(startupchecks.Config{Namespace: "analytics", Objects: checkObjects, JobCapacity: 8,
		Warehouse: checks.Warehouse{Engine: "duckdb", WorkerID: "worker", Images: checks.Images{Worker: "w@sha256:1", ContinuoDbt: "d@sha256:2",
			Validation: "v@sha256:3"}},
		RetryEvery: retry, RecheckEvery: time.Hour}, jobs, accesstest.NewFake(checkObjects), identitytest.NewRegistered(t, "default"),
		slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return s
}

// While a start-up check fails before the worker was ready, every new Run is
// refused not_ready, naming the check and its problem, and no Job is
// created; once the check passes, the next Run is taken.
func TestARunIsRefusedNotReadyWhileAStartUpCheckFails(t *testing.T) {
	jobs := checkjobstest.NewFake()
	failing := true
	jobs.Answer(func(r recipe.Recipe) checkjobstest.Behaviour {
		if r.Job.Kind == "images" && failing {
			return checkjobstest.Behaviour{Containers: map[string]checkjobstest.Ending{"validation": {Waiting: "ErrImagePull: unauthorized"}}}
		}
		return checkjobstest.Behaviour{}
	})
	checksSvc := startUpChecks(t, jobs, 50*time.Millisecond)
	select {
	case <-checksSvc.FirstRun():
	case <-time.After(5 * time.Second):
		t.Fatal("the first run of the checks never ended")
	}
	r := startWith(t, newFakeJobs(), attempts.Config{}, attempts.WithStartUpChecks(checksSvc))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check images failed: cannot pull or start v@sha256:3: ErrImagePull: unauthorized", rec.PlatformText)
	assert.False(t, r.jobs.holds("job-1"), "a refused Run leaves no Job")

	jobs.Answer(func(recipe.Recipe) checkjobstest.Behaviour { return checkjobstest.Behaviour{} })
	require.Eventually(t, func() bool { return checksSvc.Board().Proven() }, 5*time.Second, 5*time.Millisecond,
		"the failed check ran again within its retry and passed")
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	p := r.next(t)
	require.NotNil(t, p.Progress)
	assert.Equal(t, uint64(2), p.Progress.AcceptedIntent, "the worker takes work once every start-up check passed")
}

// The intents that arrive while the first run of the start-up checks goes
// on wait for its end, in number order, and are then acted on with its
// results: a worker that just started refuses no Run for checks it has not
// finished, and "done up to" stays below them meanwhile.
func TestIntentsWaitForTheFirstRunOfTheChecks(t *testing.T) {
	jobs := checkjobstest.NewFake()
	release := jobs.Hold()
	checksSvc := startUpChecks(t, jobs, time.Hour)
	r := startWith(t, newFakeJobs(), attempts.Config{FirstChecksWait: time.Minute}, attempts.WithStartUpChecks(checksSvc))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	r.nothingFor(t, 200*time.Millisecond)
	assert.Zero(t, r.owner.DoneUpTo())

	release()
	first, second := r.next(t), r.next(t)
	require.NotNil(t, first.Progress)
	require.NotNil(t, second.Progress)
	assert.Equal(t, []uint64{1, 2}, []uint64{first.Progress.AcceptedIntent, second.Progress.AcceptedIntent})
	assert.True(t, r.jobs.holds("job-1"))
	assert.True(t, r.jobs.holds("job-2"))
}

// The owner holds the intents at most FirstChecksWait: a first run that
// does not end leaves each Run refused not_ready, naming a check that has not
// run to its end.
func TestIntentsWaitForTheFirstRunAtMostItsWait(t *testing.T) {
	jobs := checkjobstest.NewFake()
	release := jobs.Hold()
	t.Cleanup(release)
	checksSvc := startUpChecks(t, jobs, time.Hour)
	r := startWith(t, newFakeJobs(), attempts.Config{FirstChecksWait: 100 * time.Millisecond}, attempts.WithStartUpChecks(checksSvc))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check images has not run to its end yet", rec.PlatformText)
}

// A Run held while the first run of the checks goes on is answered before
// its start-by time: StartByMargin before it, the owner acts on it and the
// intents before it, refusing it not_ready, naming the check that has not
// ended, rather than refused start_by_passed once its time passed; a Run with
// a later start-by time stays held and is taken once the checks passed.
func TestAHeldRunIsAnsweredBeforeItsStartByTime(t *testing.T) {
	jobs := checkjobstest.NewFake()
	release := jobs.Hold()
	t.Cleanup(release)
	checksSvc := startUpChecks(t, jobs, time.Hour)
	r := startWith(t, newFakeJobs(), attempts.Config{FirstChecksWait: time.Hour, StartByMargin: 100 * time.Millisecond},
		attempts.WithStartUpChecks(checksSvc))

	in := run(1, "a-1", "job-1")
	in.Run.StartBy = time.Now().Add(400 * time.Millisecond)
	later := run(2, "a-2", "job-2")
	later.Run.StartBy = time.Now().Add(time.Hour)
	start := time.Now()
	require.NoError(t, r.owner.Take(context.Background(), in))
	require.NoError(t, r.owner.Take(context.Background(), later))
	rec := r.nextExit(t)
	assert.Less(t, time.Since(start), 2*time.Second, "the hold of an hour ended for the Run whose start-by time came")
	assert.Equal(t, "a-1", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)
	assert.Equal(t, "worker not ready, check images has not run to its end yet", rec.PlatformText)

	r.nothingFor(t, 200*time.Millisecond)
	assert.False(t, r.jobs.holds("job-2"), "the Run with a later start-by time is still held")
	release()
	p := r.next(t)
	require.NotNil(t, p.Progress)
	assert.Equal(t, uint64(2), p.Progress.AcceptedIntent, "once the checks passed, the held Run is taken")
	assert.True(t, r.jobs.holds("job-2"))
}

// When a held Run's start-by time comes, the owner acts on every intent held
// before it too, in number order, and keeps holding the intents after it.
func TestTheIntentsHeldBeforeAnUrgentRunAreActedOnWithItInOrder(t *testing.T) {
	jobs := checkjobstest.NewFake()
	release := jobs.Hold()
	t.Cleanup(release)
	checksSvc := startUpChecks(t, jobs, time.Hour)
	r := startWith(t, newFakeJobs(), attempts.Config{FirstChecksWait: time.Hour, StartByMargin: 100 * time.Millisecond},
		attempts.WithStartUpChecks(checksSvc))

	first := run(1, "a-1", "job-1")
	first.Run.StartBy = time.Now().Add(time.Hour)
	urgent := run(2, "a-2", "job-2")
	urgent.Run.StartBy = time.Now().Add(400 * time.Millisecond)
	after := run(3, "a-3", "job-3")
	after.Run.StartBy = time.Now().Add(time.Hour)
	for _, in := range []protocol.Intent{first, urgent, after} {
		require.NoError(t, r.owner.Take(context.Background(), in))
	}

	assert.Equal(t, "a-1", r.nextExit(t).Attempt, "the Run held before the urgent one is acted on first")
	rec := r.nextExit(t)
	assert.Equal(t, "a-2", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerRefusalNotReady, rec.Refusal)

	r.nothingFor(t, 200*time.Millisecond)
	assert.False(t, r.jobs.holds("job-3"), "the Run held after the urgent one is still held")
	release()
	p := r.next(t)
	require.NotNil(t, p.Progress)
	assert.Equal(t, uint64(3), p.Progress.AcceptedIntent, "once the checks passed, the Run held after is taken")
	assert.True(t, r.jobs.holds("job-3"))
}
