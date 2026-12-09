package attempts_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeJob is one Job of fakeJobs.
type fakeJob struct {
	held     ports.HeldJob
	obs      attempt.Observation
	log      string
	deleted  bool
	sealed   *attempt.Record
	storedAt *time.Time
	// deletes counts the Delete calls, and judgedAtDelete whether the Job
	// carried a judgement the first time it was deleted.
	deletes        int
	judgedAtDelete bool
}

// fakeJobs is a cluster of Jobs a test shapes by hand.
type fakeJobs struct {
	mu        sync.Mutex
	jobs      map[string]*fakeJob
	taken     map[string]bool // names another attempt's Job holds
	createErr error
	creates   int
	// createHangs makes Create wait until its context ends, as a Kubernetes
	// API that does not answer does; createdThenHangs creates the Job first,
	// as an API that created it but whose answer never came does.
	createHangs      bool
	createdThenHangs bool
	changes   chan string
	// judgeErr makes every Judge fail; judges counts the calls.
	judgeErr error
	judges   int
	// podsOutliveDelete makes a deleted Job keep its pods, as Kubernetes does
	// while they terminate: the Job is deleting until the test shows its pods
	// finished.
	podsOutliveDelete bool
	// listed counts the List calls, and listErr makes each fail.
	listed  int
	listErr error
}

// failListing makes List fail with err until it is called with nil.
func (f *fakeJobs) failListing(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = err
}

func newFakeJobs() *fakeJobs {
	return &fakeJobs{jobs: map[string]*fakeJob{}, taken: map[string]bool{}, changes: make(chan string, 64)}
}

func (f *fakeJobs) Create(ctx context.Context, att string, intent uint64, r recipe.Recipe) (time.Time, bool, error) {
	f.mu.Lock()
	hangs, created := f.createHangs, f.createdThenHangs
	f.mu.Unlock()
	if hangs || created {
		f.mu.Lock()
		f.creates++
		if created {
			f.jobs[r.Job.Name] = &fakeJob{held: ports.HeldJob{Name: r.Job.Name, Attempt: att, Intent: intent, CreatedAt: time.Now(),
				Deadline: time.Duration(r.Job.DeadlineSeconds) * time.Second}, obs: attempt.Observation{JobPresent: true}}
		}
		f.mu.Unlock()
		<-ctx.Done()
		return time.Time{}, false, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.creates++
	name := r.Job.Name
	if f.taken[name] {
		return time.Time{}, false, fmt.Errorf("%w: %s", ports.ErrNameTaken, name)
	}
	if f.createErr != nil {
		return time.Time{}, false, f.createErr
	}
	if j, ok := f.jobs[name]; ok {
		return j.held.CreatedAt, true, nil
	}
	f.jobs[name] = &fakeJob{held: ports.HeldJob{Name: name, Attempt: att, Run: r.Job.Labels[recipe.RunLabel], Intent: intent, CreatedAt: time.Now(),
		StartTimeout: time.Duration(r.Job.StartTimeoutSeconds) * time.Second, Deadline: time.Duration(r.Job.DeadlineSeconds) * time.Second,
		StopOnStartError: r.Job.StopOnStartError}, obs: attempt.Observation{JobPresent: true}}
	return f.jobs[name].held.CreatedAt, false, nil
}

func (f *fakeJobs) Observe(_ context.Context, name string) (attempt.Observation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[name]
	if !ok {
		return attempt.Observation{}, nil
	}
	return j.obs, nil
}

// Judge notes the judgement on the Job.
func (f *fakeJobs) Judge(_ context.Context, name string, judged attempt.Judged) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.judges++
	if f.judgeErr != nil {
		return f.judgeErr
	}
	f.jobs[name].held.Judged = &judged
	return nil
}

// Delete deletes the Job: its pods and the Job are gone at once, or, with
// podsOutliveDelete, the Job is deleting and its pods stay.
func (f *fakeJobs) Delete(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j, ok := f.jobs[name]; ok {
		if j.deletes == 0 {
			j.judgedAtDelete = j.held.Judged != nil
		}
		j.deletes++
		if f.podsOutliveDelete {
			j.obs.JobDeleting = true
			return nil
		}
		j.deleted = true
		j.obs = attempt.Observation{}
	}
	return nil
}

func (f *fakeJobs) ReadLog(_ context.Context, name string) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.jobs[name].log, true, nil
}

func (f *fakeJobs) Seal(_ context.Context, name string, rec attempt.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[name].sealed = &rec
	return nil
}

func (f *fakeJobs) MarkStored(_ context.Context, name string, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.jobs[name].storedAt = &at
	return nil
}

func (f *fakeJobs) List(context.Context) ([]ports.HeldJob, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listed++
	if f.listErr != nil {
		return nil, f.listErr
	}
	var out []ports.HeldJob
	for _, j := range f.jobs {
		if j.deleted {
			continue
		}
		h := j.held
		h.Sealed, h.StoredAt = j.sealed, j.storedAt
		out = append(out, h)
	}
	return out, nil
}

func (f *fakeJobs) Changes() <-chan string { return f.changes }

// set changes what the Job shows.
func (f *fakeJobs) set(name string, obs attempt.Observation, log string) {
	f.mu.Lock()
	f.jobs[name].obs, f.jobs[name].log = obs, log
	f.mu.Unlock()
	f.changes <- name
}

// setQuietly changes what the Job shows without telling the worker that it
// changed, so it learns of it at its next check or when it looks.
func (f *fakeJobs) setQuietly(name string, obs attempt.Observation) {
	f.mu.Lock()
	f.jobs[name].obs = obs
	f.mu.Unlock()
}

func (f *fakeJobs) job(name string) fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	if j, ok := f.jobs[name]; ok {
		return *j
	}
	return fakeJob{}
}

// fakeFiles stores every log it is handed.
type fakeFiles struct {
	mu   sync.Mutex
	logs map[string]string
}

func (f *fakeFiles) DeliverLog(_ context.Context, att, log string) (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logs[att] = log
	return "logs/" + att + ".log", "", nil
}

type rig struct {
	owner *attempts.Owner
	jobs  *fakeJobs
	files *fakeFiles
}

func start(t *testing.T, jobs *fakeJobs) rig {
	t.Helper()
	return startWith(t, jobs, attempts.Config{})
}

// startWith starts an owner whose clocks are the test's, with cfg's settings
// where it sets any: a zero field keeps the test's value.
func startWith(t *testing.T, jobs *fakeJobs, cfg attempts.Config, opts ...attempts.Option) rig {
	t.Helper()
	files := &fakeFiles{logs: map[string]string{}}
	base := attempts.Config{Check: 10 * time.Millisecond, Resend: time.Hour, JobTTL: 50 * time.Millisecond,
		Cleanup: 10 * time.Millisecond, CreateBackoff: time.Millisecond, StoreWait: 200 * time.Millisecond,
		StopPoll: 5 * time.Millisecond, StopWarn: 5 * time.Second}
	set := func(d *time.Duration, v time.Duration) {
		if v > 0 {
			*d = v
		}
	}
	set(&base.Check, cfg.Check)
	set(&base.Resend, cfg.Resend)
	set(&base.JobTTL, cfg.JobTTL)
	set(&base.Cleanup, cfg.Cleanup)
	set(&base.CreateBackoff, cfg.CreateBackoff)
	set(&base.StoreWait, cfg.StoreWait)
	set(&base.DeadlineGrace, cfg.DeadlineGrace)
	set(&base.StopWarn, cfg.StopWarn)
	set(&base.StopPoll, cfg.StopPoll)
	if cfg.CreateTries > 0 {
		base.CreateTries = cfg.CreateTries
	}
	o := attempts.New(base, jobs, slog.New(slog.NewTextHandler(io.Discard, nil)), opts...)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, o.Restore(ctx))
	go o.Run(ctx, files)
	return rig{owner: o, jobs: jobs, files: files}
}

func run(number uint64, att, name string) protocol.Intent {
	return protocol.Intent{Number: number, Epoch: 1, Run: &protocol.Run{Attempt: att, StartBy: time.Now().Add(time.Minute),
		Recipe: recipe.Recipe{Version: recipe.Version, Job: recipe.Job{Name: name, Kind: recipe.KindTask,
			Labels: map[string]string{"app": "dbt-job"}, StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true},
			Containers: []recipe.Container{{Name: "dbt-job", Image: "acme/sales@sha256:aa", Profile: recipe.ProfileBase}}}}}
}

// next returns the next message the owner hands the connector.
func (r rig) next(t *testing.T) protocol.Outgoing {
	t.Helper()
	select {
	case m := <-r.owner.Out():
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("the owner sent nothing")
		return protocol.Outgoing{}
	}
}

// nextExit skips progress until an exit record arrives.
func (r rig) nextExit(t *testing.T) attempt.Record {
	t.Helper()
	for {
		if m := r.next(t); m.Exit != nil {
			return *m.Exit
		}
	}
}

// exitsOf returns the exit records among msgs.
func exitsOf(msgs []protocol.Outgoing) []attempt.Record {
	var out []attempt.Record
	for _, m := range msgs {
		if m.Exit != nil {
			out = append(out, *m.Exit)
		}
	}
	return out
}

func ended(exit int32) attempt.Observation {
	at := time.Now()
	return attempt.Observation{JobPresent: true, JobFailed: exit != 0, JobSucceeded: exit == 0, Pods: []attempt.Pod{{
		Phase: map[bool]string{true: attempt.PhaseSucceeded, false: attempt.PhaseFailed}[exit == 0],
		Main:  attempt.Container{Name: "dbt-job", StartedAt: &at, Terminated: true, ExitCode: exit, FinishedAt: &at}}}}
}

// A Run creates its Job and is reported accepted with "done up to"; a Run
// sent again is skipped.
func TestARunCreatesItsJobAndIsAccepted(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(7, "a-1", "job-1")))

	m := r.next(t)
	require.NotNil(t, m.Progress)
	assert.Equal(t, protocol.Progress{Attempt: "a-1", AcceptedIntent: 7, DoneUpTo: 7}, *m.Progress)
	assert.Equal(t, uint64(7), r.owner.DoneUpTo())

	require.NoError(t, r.owner.Take(context.Background(), run(7, "a-1", "job-1")))
	require.NoError(t, r.owner.Take(context.Background(), run(8, "a-2", "job-2")))
	assert.Equal(t, uint64(8), r.next(t).Progress.AcceptedIntent, "the repeated Run was skipped")
	assert.Equal(t, 2, r.jobs.creates)
}

// A Job that ends is followed to its end: its main container's start is
// reported, its log delivered, and its exit record sealed on the Job before
// it is sent; once stored, the Job is deleted after the debugging window.
func TestAnAttemptIsFollowedToItsSealedRecord(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	at := time.Now()
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Running",
		Main: attempt.Container{Name: "dbt-job", StartedAt: &at}}}}, "")
	running := r.next(t)
	require.NotNil(t, running.Progress)
	require.NotNil(t, running.Progress.Running)
	assert.Equal(t, "dbt-job", running.Progress.Running.Container)
	assert.True(t, running.Progress.Running.Main)

	log := strings.Repeat("| 1 | 2 |\n", 30) + "Database Error: division by zero"
	r.jobs.set("job-1", ended(1), log)
	rec := r.nextExit(t)

	assert.Equal(t, pkgmodel.WorkerEndingNone, rec.Ending)
	assert.Equal(t, uint64(1), rec.Intent)
	assert.Equal(t, "logs/a-1.log", rec.LogLocation)
	assert.Equal(t, log, r.files.logs["a-1"], "the full log is delivered")
	assert.Contains(t, rec.LastLines, "more rows like these were cut")
	assert.Contains(t, rec.LastLines, "Database Error: division by zero")
	require.NotNil(t, r.jobs.job("job-1").sealed, "sealed before it was sent")
	assert.Equal(t, rec.Digest, r.jobs.job("job-1").sealed.Digest)

	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: rec.Digest})
	require.Eventually(t, func() bool { return r.jobs.job("job-1").deleted }, 5*time.Second, 10*time.Millisecond,
		"deleted once the debugging window passed")
}

// A Job that cannot start is deleted at once, and its attempt ends with the
// word for why.
func TestAStartErrorDeletesTheJob(t *testing.T) {
	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		Main: attempt.Container{Name: "dbt-job", WaitingReason: "ErrImagePull", WaitingMessage: "denied"}}}}, "")

	rec := r.nextExit(t)
	assert.True(t, r.jobs.job("job-1").deleted)
	assert.Equal(t, pkgmodel.WorkerEndingImagePullFailed, rec.Ending)
	assert.Equal(t, "ErrImagePull: denied", rec.PlatformText)
}

// A name another attempt's Job holds gets no Job; the record carries "done
// up to", which stays below that Run until execution-controller stored it.
func TestANameTakenIsAnsweredWithoutAJob(t *testing.T) {
	jobs := newFakeJobs()
	jobs.taken["job-1"] = true
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingNameTaken, rec.Ending)
	assert.Equal(t, uint64(3), rec.DoneUpTo)
	assert.Equal(t, uint64(2), r.owner.DoneUpTo(), "held below the unstored record")

	again := exitsOf(r.owner.Snapshot())
	require.Len(t, again, 1)
	assert.Equal(t, rec.Digest, again[0].Digest, "listed in the snapshot until stored")
	r.owner.Stored(protocol.ExitStored{Attempt: "a-1", Digest: rec.Digest})
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 3 }, time.Second, 5*time.Millisecond)
}

// A recipe the worker cannot follow is refused; a Job Kubernetes refuses on
// every try is a failed launch.
func TestARunWithoutAJobIsRefusedOrFailsToLaunch(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	bad := run(1, "a-1", "job-1")
	bad.Run.Recipe.Version = 9
	require.NoError(t, r.owner.Take(context.Background(), bad))
	refused := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, refused.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalRecipeUnsupported, refused.Refusal)
	assert.Contains(t, refused.PlatformText, "recipe version 9")

	jobs.mu.Lock()
	jobs.createErr = errors.New("the API server is down")
	jobs.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	failed := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingLaunchFailed, failed.Ending)
	assert.Contains(t, failed.PlatformText, "the API server is down")
	jobs.mu.Lock()
	defer jobs.mu.Unlock()
	assert.Equal(t, 3, jobs.creates, "three tries; the refused recipe made none")
}

// A restarted worker finds its Jobs by their notes: a sealed record not yet
// stored is in its snapshot, and a Job still running is followed.
func TestARestartedWorkerFindsItsJobs(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-1", Intent: 1, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now()},
		obs: ended(0), sealed: &sealed}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: time.Now(),
		StartTimeout: time.Hour, Deadline: time.Hour}, obs: attempt.Observation{JobPresent: true}}
	r := start(t, jobs)

	r.owner.Welcomed(2)
	listed := exitsOf(r.owner.Snapshot())
	require.Len(t, listed, 1)
	assert.Equal(t, sealed.Digest, listed[0].Digest)
	jobs.set("job-2", ended(0), "done")
	rec := r.nextExit(t)
	assert.Equal(t, "a-2", rec.Attempt)
	assert.True(t, rec.JobSucceeded)
}

// An adopted Job's start timeout counts from when the Job was created, not
// from when the worker adopted it: a Run sent again gives the pod no more
// time.
func TestAnAdoptedJobsStartTimeoutCountsFromItsCreation(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1,
		CreatedAt: time.Now().Add(-20 * time.Minute)}, obs: attempt.Observation{JobPresent: true}, deleted: true}
	r := start(t, jobs)
	jobs.mu.Lock()
	jobs.jobs["job-1"].deleted = false
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))

	rec := r.nextExit(t)
	assert.Equal(t, pkgmodel.WorkerEndingStartTimeout, rec.Ending, "15 minutes passed since the Job was created")
}

// A Run the worker refused, whose record execution-controller never stored,
// is sent again after a restart of the worker, which has forgotten it, and
// is refused again with the same answer.
func TestARefusalNeverStoredIsRefusedAgain(t *testing.T) {
	bad := run(4, "a-1", "job-1")
	bad.Run.Recipe.Version = 9
	first := start(t, newFakeJobs())
	require.NoError(t, first.owner.Take(context.Background(), bad))
	refused := first.nextExit(t)
	assert.Equal(t, uint64(3), first.owner.DoneUpTo(), "the unstored refusal holds done up to below it")

	restarted := start(t, newFakeJobs())
	restarted.owner.Welcomed(3)
	require.NoError(t, restarted.owner.Take(context.Background(), bad))
	again := restarted.nextExit(t)
	assert.Equal(t, refused.Ending, again.Ending)
	assert.Equal(t, refused.Refusal, again.Refusal)
	assert.Equal(t, refused.PlatformText, again.PlatformText)
	assert.Equal(t, uint64(4), again.DoneUpTo)
}
