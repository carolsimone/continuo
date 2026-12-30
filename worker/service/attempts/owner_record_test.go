package attempts_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgmetrics "github.com/carolsimone/continuo/pkg/metrics"
	"github.com/carolsimone/continuo/pkg/recipe"
	workermetrics "github.com/carolsimone/continuo/worker/adapters/metrics"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/carolsimone/continuo/worker/service/attempts"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventWords returns the event word of each line of events, in order.
func eventWords(events []map[string]any) []string {
	var out []string
	for _, e := range events {
		out = append(out, e["event"].(string))
	}
	return out
}

// A Run whose recipe breaks one of the worker's rules creates no Job: its exit
// record is refused, names the rule and says it in a sentence, the worker's
// own metric counts it by its rule, and the local record has the recipe
// received and its refusal with the rule.
func TestARunThatBreaksARuleIsRefusedWithItsRule(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*recipe.Recipe)
		rule   pkgmodel.WorkerRefusal
		text   string
	}{
		"an image by tag": {func(r *recipe.Recipe) { mainOf(r).Image = "acme/sales:v1" }, pkgmodel.WorkerRefusalImageWithoutDigest,
			"refused (image_without_digest): container dbt-job runs the image acme/sales:v1, which names no sha256 digest"},
		"an image from another registry": {func(r *recipe.Recipe) { mainOf(r).Image = "registry.evil.io/sales@" + teamDigest },
			pkgmodel.WorkerRefusalImageNotAllowed, "refused (image_not_allowed): container dbt-job runs the image registry.evil.io/sales@" + teamDigest +
				", which is under none of the repositories the worker allows (WORKER_ALLOWED_IMAGES)"},
		"a deadline over the maximum": {func(r *recipe.Recipe) { r.Job.MachineTimeoutSeconds, r.Job.DeadlineSeconds = 86400, 612001 }, pkgmodel.WorkerRefusalDeadlineOverCap,
			"refused (deadline_over_cap): the Job's deadline of 698401 seconds is over the worker's maximum (WORKER_MAX_DEADLINE_SECONDS)"},
		"a fix's code with a verify login its project does not map": {func(r *recipe.Recipe) {
			r.Job.Fix = true
			mainOf(r).Roles = []recipe.Role{{Name: pkgmodel.SecretRoleWarehouseVerify}}
		}, pkgmodel.WorkerRefusalUnknownSecretRole,
			"refused (unknown_secret_role): container dbt-job names the role warehouse_verify, which the worker's settings (WORKER_SECRET_ROLES) map to no Secret for the project sales"},
	} {
		t.Run(name, func(t *testing.T) {
			jobs := newFakeJobs()
			reg := pkgmetrics.New("worker")
			r := startWith(t, jobs, attempts.Config{}, attempts.WithRefusals(workermetrics.New(reg)))
			intent := run(1, "a-1", "job-1")
			tc.change(&intent.Run.Recipe)
			require.NoError(t, r.owner.Take(context.Background(), intent))

			rec := r.nextExit(t)
			assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
			assert.Equal(t, tc.rule, rec.Refusal)
			assert.Equal(t, tc.text, rec.PlatformText)
			assert.False(t, jobs.holds("job-1"), "no Job is created")
			assert.Contains(t, scrape(reg), `continuo_worker_refusals_total{component="worker",rule="`+string(tc.rule)+`"} 1`+"\n")
			events := r.record.events()
			require.Equal(t, []string{"recipe_received", "recipe_refused"}, eventWords(events))
			assert.Equal(t, string(tc.rule), events[1]["rule"])
		})
	}
}

// The worker's own log has one line for every recipe it receives, with the
// recipe's digest, its project and each container's name, image, roles and
// command, and
// one line for each decision: the recipe accepted, and its Job created.
func TestTheLocalRecordHasALineForTheRecipeAndEachDecision(t *testing.T) {
	r := start(t, newFakeJobs())
	intent := run(7, "a-1", "job-1")
	mainOf(&intent.Run.Recipe).Command = []string{"/continuo-bin/mask", "--", "dbt", "run", "--select", "fct_orders"}
	mainOf(&intent.Run.Recipe).Roles = []recipe.Role{{Name: pkgmodel.SecretRoleWarehouse}, {Name: pkgmodel.SecretRoleCSVSource}}
	require.NoError(t, r.owner.Take(context.Background(), intent))
	require.NotNil(t, r.next(t).Progress)

	events := r.record.events()
	require.Equal(t, []string{"recipe_received", "recipe_accepted", "job_created"}, eventWords(events))
	raw, err := recipe.Encode(intent.Run.Recipe)
	require.NoError(t, err)
	sum := sha256.Sum256(raw)
	received := events[0]
	assert.Equal(t, "sha256:"+hex.EncodeToString(sum[:]), received["recipe_digest"])
	assert.InDelta(t, 7, received["number"], 0)
	assert.Equal(t, "a-1", received["attempt"])
	assert.Equal(t, "job-1", received["job_name"])
	assert.Equal(t, "sales", received["project"])
	assert.Equal(t, []any{
		map[string]any{"name": "mask-setup", "image": continuoDbtImage, "roles": []any{}, "command": []any{"/mask", "install", "/continuo-bin"}},
		map[string]any{"name": "dbt-job", "image": "acme/sales@" + teamDigest, "roles": []any{"csv_source", "warehouse"},
			"command": []any{"/continuo-bin/mask", "--", "dbt", "run", "--select", "fct_orders"}},
	}, received["containers"])
	for _, e := range events[1:] {
		assert.Equal(t, "a-1", e["attempt"])
		assert.Equal(t, "job-1", e["job_name"])
	}
	assert.Equal(t, false, events[2]["adopted"])
}

// Every Job the worker deletes has its line in the local record, with why:
// the word it judged a Job by that cannot run, stopped for a Stop, and the
// debugging window passed for a Job whose record was stored.
func TestEveryDeletedJobHasItsLineInTheLocalRecord(t *testing.T) {
	deleted := func(r rig) []map[string]any {
		var out []map[string]any
		for _, e := range r.record.events() {
			if e["event"] == "job_deleted" {
				out = append(out, e)
			}
		}
		return out
	}

	r := start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	r.jobs.set("job-1", attempt.Observation{JobPresent: true, Pods: []attempt.Pod{{Phase: "Pending",
		Main: attempt.Container{Name: "dbt-job", WaitingReason: "ErrImagePull", WaitingMessage: "denied"}}}}, "")
	r.nextExit(t)
	require.Len(t, deleted(r), 1)
	assert.Equal(t, map[string]any{"job_name": "job-1", "attempt": "a-1", "why": string(pkgmodel.WorkerEndingImagePullFailed)},
		pick(deleted(r)[0], "job_name", "attempt", "why"))

	r = start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-2", "job-2")))
	r.next(t)
	r.jobs.mu.Lock()
	r.jobs.podsOutliveDelete = false
	r.jobs.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-2")))
	require.Eventually(t, func() bool { return len(deleted(r)) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, string(pkgmodel.WorkerEndingStopped), deleted(r)[0]["why"])

	r = start(t, newFakeJobs())
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-3", "job-3")))
	r.next(t)
	r.jobs.set("job-3", ended(0), "done")
	rec := r.nextExit(t)
	r.owner.Stored(protocol.ExitStored{Attempt: "a-3", Digest: rec.Digest})
	require.Eventually(t, func() bool { return len(deleted(r)) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, map[string]any{"job_name": "job-3", "attempt": "a-3", "why": "debugging_window_passed"},
		pick(deleted(r)[0], "job_name", "attempt", "why"))
}

// A Job is deleted once, with one job_deleted line, when a Stop judges it while
// the owner's checks read it: of the Stop and a check that finds the Job
// judged and standing, the one that starts deleting first deletes it, and the
// other leaves it.
func TestAJobAStopDeletesIsDeletedOnceWhileChecksReadIt(t *testing.T) {
	jobs := newFakeJobs()
	r := start(t, jobs)
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	r.next(t)
	held, release := jobs.holdNextJudge()
	require.NoError(t, r.owner.Take(context.Background(), stop(2, "a-1")))
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("no one noted the judgement on the Job")
	}
	// Ten checks (Check is 10ms) read the judged Job, still standing, while
	// the first note waits.
	time.Sleep(100 * time.Millisecond)
	close(release)
	require.Eventually(t, func() bool { return r.owner.DoneUpTo() == 2 }, 5*time.Second, 10*time.Millisecond,
		"the Stop settles once the Job is gone")
	// The checks send the exit record once the Job is gone, after any
	// deletion they started.
	assert.Equal(t, pkgmodel.WorkerEndingStopped, r.nextExit(t).Ending)

	jobs.mu.Lock()
	deletes := jobs.jobs["job-1"].deletes
	jobs.mu.Unlock()
	assert.Equal(t, 1, deletes, "the Job is deleted once")
	assert.Len(t, r.record.named("job_deleted"), 1, "the local record holds one job_deleted line")
}

// pick returns the fields of m that keys name.
func pick(m map[string]any, keys ...string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		out[k] = m[k]
	}
	return out
}

// The worker's rules decide whether a Job is created, never the fate of one it
// already follows: a restarted worker whose rules are now stricter, sent again
// the Run of a Job it found running, or of a Job whose exit record is sealed
// and not stored, reports the Run accepted, or sends the record again, and
// refuses nothing, so no second exit record competes with the Job's own.
func TestARunSentAgainForAJobTheWorkerHoldsIsNotRefusedByTheRules(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-2", Intent: 2, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: time.Now()},
		live: ended(0), sealed: &sealed}
	stricter := rules.Rules{AllowedImages: []string{"ghcr.io/carolsimone"}, MaxDeadlineSeconds: 60, SecretRoles: secretroles.Map{}}
	r := startWith(t, jobs, attempts.Config{}, attempts.WithRules(stricter))

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of a Job the worker follows is reported accepted")
	assert.Equal(t, uint64(1), m.Progress.AcceptedIntent)

	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	rec := r.nextExit(t)
	assert.Equal(t, sealed.Digest, rec.Digest, "the sealed record is sent again")
	for _, e := range r.record.events() {
		assert.NotEqual(t, "recipe_refused", e["event"], "nothing is refused")
		assert.NotEqual(t, "recipe_accepted", e["event"], "no rule judged the recipe, so it is not recorded accepted")
	}
	sentAgain := r.record.named("run_sent_again")
	require.Len(t, sentAgain, 2, "each Run sent again has its line")
	assert.Equal(t, map[string]any{"attempt": "a-1", "answer": "accepted"}, pick(sentAgain[0], "attempt", "answer"))
	assert.Equal(t, map[string]any{"attempt": "a-2", "answer": "record"}, pick(sentAgain[1], "attempt", "answer"))
}

// A Run sent again for an attempt the worker follows, or whose record it
// sealed, is answered as before whatever it now carries: neither a run a
// StopRun stopped, nor a clock off, nor a start-by time that passed while the
// worker was away, nor a recipe the worker cannot follow refuses it, so no
// refusal takes the place of the attempt's own record.
func TestARunSentAgainIsAnsweredAsBeforeWhateverItCarries(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-2", Intent: 2, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: time.Now()},
		live: ended(0), sealed: &sealed}
	var gauge clock.Gauge
	gauge.Note(clockAhead(15 * time.Second))
	r := startWith(t, jobs, attempts.Config{}, attempts.WithClock(&gauge))
	require.NoError(t, r.owner.Take(context.Background(), stopRun(3, "run-1")))

	sentAgain := func(number uint64, att, name string) protocol.Intent {
		in := run(number, att, name)
		in.Run.Recipe.Job.Labels = map[string]string{"app": "dbt-job", recipe.RunLabel: "run-1"}
		in.Run.StartBy = time.Now().Add(-time.Hour)
		in.Run.Recipe.Version = 99
		return in
	}
	require.NoError(t, r.owner.Take(context.Background(), sentAgain(4, "a-1", "job-1")))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of the Job the worker follows is reported accepted")
	assert.Equal(t, uint64(4), m.Progress.AcceptedIntent)

	require.NoError(t, r.owner.Take(context.Background(), sentAgain(5, "a-2", "job-2")))
	rec := r.nextExit(t)
	assert.Equal(t, sealed.Digest, rec.Digest, "the sealed record is sent again, not replaced by a refusal")
	assert.Empty(t, r.record.named("recipe_refused"))
	assert.Equal(t, []string{"job_found", "recipe_received", "run_sent_again", "recipe_received", "run_sent_again"}, eventWords(r.record.events()))
}

// Only the Run of the attempt whose Job the worker follows skips the rules: a
// Run of another attempt that names the same Job is judged by them, and one
// that passes them finds the name taken, since the worker holds it for the
// first attempt.
func TestARunOfAnotherAttemptNamingAJobTheWorkerHoldsIsJudgedByTheRules(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	r := startWith(t, jobs, attempts.Config{CreateTries: 1})

	bad := run(2, "a-9", "job-1")
	mainOf(&bad.Run.Recipe).Image = "evil.io/x:latest"
	require.NoError(t, r.owner.Take(context.Background(), bad))
	rec := r.nextExit(t)
	assert.Equal(t, "a-9", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingRefused, rec.Ending)
	assert.Equal(t, pkgmodel.WorkerRefusalImageWithoutDigest, rec.Refusal)

	require.NoError(t, r.owner.Take(context.Background(), run(3, "a-8", "job-1")))
	rec = r.nextExit(t)
	assert.Equal(t, "a-8", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingNameTaken, rec.Ending)

	jobs.mu.Lock()
	assert.Equal(t, "a-1", jobs.jobs["job-1"].held.Attempt, "the Job stays the first attempt's")
	jobs.mu.Unlock()
	assert.Equal(t, []string{"job_found", "recipe_received", "recipe_refused", "recipe_received", "recipe_accepted", "job_not_created"},
		eventWords(r.record.events()))
}

// A Run of the attempt whose Job the worker follows creates no Job, even when
// that Job is gone from Kubernetes and the worker has not let go of it yet:
// the rules are skipped only for a Job the worker already follows, so a Job
// it created here would be one no rule judged. The worker reports the Run
// accepted and judges the Job it follows, gone, as it judges any other.
func TestARunOfTheAttemptWhoseJobIsGoneCreatesNoJob(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	r := startWith(t, jobs, attempts.Config{Check: time.Hour, CreateTries: 1})
	jobs.mu.Lock()
	delete(jobs.jobs, "job-1")
	jobs.mu.Unlock()

	again := run(2, "a-1", "job-1")
	mainOf(&again.Run.Recipe).Image = "evil.io/x:latest"
	require.NoError(t, r.owner.Take(context.Background(), again))
	m := r.next(t)
	require.NotNil(t, m.Progress, "the Run of the attempt the worker follows is reported accepted")
	assert.Equal(t, uint64(2), m.Progress.AcceptedIntent)
	jobs.mu.Lock()
	_, created := jobs.jobs["job-1"]
	jobs.mu.Unlock()
	assert.False(t, created, "no Job is created for a Run no rule judged")
	assert.Equal(t, []string{"job_found", "recipe_received", "run_sent_again"}, eventWords(r.record.events()),
		"the record says no Job was created or adopted: the worker asked Kubernetes nothing")
}

// A worker that starts writes a job_found line for every Job of its own it
// finds and follows, so a Job a stop's cut creation left in Kubernetes, which
// no job_created line names, still has its line in the local record. A Job
// whose record is sealed was followed before and gets none.
func TestEveryJobTheWorkerFindsAtStartHasItsLineInTheLocalRecord(t *testing.T) {
	jobs := newFakeJobs()
	sealed := attempt.Record{Attempt: "a-2", Intent: 2, Ending: pkgmodel.WorkerEndingNone}.Sealed()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	jobs.jobs["job-2"] = &fakeJob{held: ports.HeldJob{Name: "job-2", Attempt: "a-2", Intent: 2, CreatedAt: time.Now()},
		live: ended(0), sealed: &sealed}
	r := startWith(t, jobs, attempts.Config{Check: time.Hour})

	found := r.record.named("job_found")
	require.Len(t, found, 1)
	assert.Equal(t, map[string]any{"attempt": "a-1", "job_name": "job-1"}, pick(found[0], "attempt", "job_name"))
}

// A worker that stops while it tries to create a Job answers the Run with
// nothing: the creation was cut, not refused on every try, so no exit record
// says launch_failed. Its local record says the creation was cut and that
// Kubernetes may have saved the Job, which the restarted worker then follows.
// The Run stays unanswered, and execution-controller sends it again to the
// restarted worker. An intent queued behind it is not acted on: its answer
// would carry a "done up to" past the cut Run.
func TestARunWhoseCreationTheWorkersStopCutsIsNotAnswered(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-9"] = &fakeJob{held: ports.HeldJob{Name: "job-9", Attempt: "a-9", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	jobs.createErr = errors.New("the API server is slow")
	r := startWith(t, jobs, attempts.Config{Check: time.Hour, CreateTries: 3, CreateBackoff: time.Hour})

	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	require.Eventually(t, func() bool {
		jobs.mu.Lock()
		defer jobs.mu.Unlock()
		return jobs.creates == 1
	}, 5*time.Second, time.Millisecond, "the first creation try fails and the owner waits before the next")
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-9", "job-9")))
	r.stop()

	r.nothingFor(t, 200*time.Millisecond)
	assert.Empty(t, r.record.named("job_not_created"), "the creation was cut, not refused on every try")
	assert.Equal(t, []string{"job_found", "recipe_received", "recipe_accepted", "job_creation_cut"}, eventWords(r.record.events()),
		"the record says the creation was cut, and no intent is acted on after the stop")
}

// A name the worker still holds for another attempt is taken, even when its
// Job is already gone from Kubernetes (deleted, and not yet let go): the Run
// creates no Job the worker would not follow.
func TestARunOfAnotherAttemptNamingAJobTheWorkerStillHoldsCreatesNoJob(t *testing.T) {
	jobs := newFakeJobs()
	jobs.jobs["job-1"] = &fakeJob{held: ports.HeldJob{Name: "job-1", Attempt: "a-1", Intent: 1, CreatedAt: time.Now(),
		Limits: attempt.Limits{Start: time.Hour, Deadline: time.Hour}}, live: attempt.Observation{JobPresent: true}}
	r := startWith(t, jobs, attempts.Config{Check: time.Hour, CreateTries: 1})
	jobs.mu.Lock()
	delete(jobs.jobs, "job-1")
	jobs.mu.Unlock()

	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-8", "job-1")))
	rec := r.nextExit(t)
	assert.Equal(t, "a-8", rec.Attempt)
	assert.Equal(t, pkgmodel.WorkerEndingNameTaken, rec.Ending)
	jobs.mu.Lock()
	_, created := jobs.jobs["job-1"]
	jobs.mu.Unlock()
	assert.False(t, created, "no Job of the name is created for the other attempt")
	lines := r.record.named("job_not_created")
	require.Len(t, lines, 1)
	assert.Equal(t, "name_taken", lines[0]["why"])
}

// A Run whose recipe passed the rules but whose Job the worker could not
// create has its line in the local record: job_not_created, with why, the
// worker_ending of its record (name_taken, launch_failed).
func TestARunWhoseJobIsNotCreatedHasItsLineInTheLocalRecord(t *testing.T) {
	jobs := newFakeJobs()
	jobs.taken["job-1"] = true
	r := startWith(t, jobs, attempts.Config{CreateTries: 1})
	require.NoError(t, r.owner.Take(context.Background(), run(1, "a-1", "job-1")))
	assert.Equal(t, pkgmodel.WorkerEndingNameTaken, r.nextExit(t).Ending)

	jobs.mu.Lock()
	jobs.createErr = errors.New("the API server is down")
	jobs.mu.Unlock()
	require.NoError(t, r.owner.Take(context.Background(), run(2, "a-2", "job-2")))
	assert.Equal(t, pkgmodel.WorkerEndingLaunchFailed, r.nextExit(t).Ending)

	var lines []map[string]any
	for _, e := range r.record.events() {
		lines = append(lines, pick(e, "event", "attempt", "why"))
	}
	assert.Equal(t, []map[string]any{
		{"event": "recipe_received", "attempt": "a-1", "why": nil},
		{"event": "recipe_accepted", "attempt": "a-1", "why": nil},
		{"event": "job_not_created", "attempt": "a-1", "why": "name_taken"},
		{"event": "recipe_received", "attempt": "a-2", "why": nil},
		{"event": "recipe_accepted", "attempt": "a-2", "why": nil},
		{"event": "job_not_created", "attempt": "a-2", "why": "launch_failed"},
	}, lines)
}

// The local record is written whatever level the worker's own log runs at:
// its lines go to the record's logger, so a worker that logs only errors
// still records every recipe received and every decision.
func TestTheLocalRecordKeepsEveryLineWhenTheOwnersLogIsAtErrorLevel(t *testing.T) {
	ops, record := &logLines{}, &logLines{}
	o := attempts.New(attempts.Config{Check: time.Hour, Resend: time.Hour, JobTTL: time.Hour, Cleanup: time.Hour,
		CreateBackoff: time.Millisecond, StoreWait: time.Second, StopPoll: time.Millisecond, StopWarn: time.Hour}, newFakeJobs(),
		slog.New(slog.NewJSONHandler(ops, &slog.HandlerOptions{Level: slog.LevelError})),
		attempts.WithRules(testRules), attempts.WithPolicy(holdingTestPolicy()), attempts.WithRecord(slog.New(slog.NewJSONHandler(record, nil))))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	require.NoError(t, o.Restore(ctx))
	go o.Run(ctx, &fakeFiles{logs: map[string]string{}}, nil, nil, nil)

	require.NoError(t, o.Take(ctx, run(1, "a-1", "job-1")))
	bad := run(2, "a-2", "job-2")
	mainOf(&bad.Run.Recipe).Image = "acme/sales:v1"
	require.NoError(t, o.Take(ctx, bad))
	require.Eventually(t, func() bool { return len(record.events()) == 5 }, 5*time.Second, 10*time.Millisecond)

	assert.Equal(t, []string{"recipe_received", "recipe_accepted", "job_created", "recipe_received", "recipe_refused"},
		eventWords(record.events()))
}
