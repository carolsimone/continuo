// Package attempts owns every attempt the worker runs, from its Run intent to
// the deletion of its Job: it acts on intents in number order (a Run creates
// the Job a recipe describes, or adopts the attempt's own of that name; a
// Stop ends an attempt and waits until no pod of it can run; a Claim tells
// what the worker holds of an attempt and starts nothing), follows each Job
// from the watch's copy, reading it live before a step that cannot be
// undone, tells what it knows of each attempt as it happens (when its Job was
// created and the memory limit of its main container, its pod, the machine the
// pod runs on and since when, when its main container started, and what the
// telemetry process in that container tells: when the node's code started and
// its runtime exited), ends an attempt that cannot start or one of whose time
// limits passed (its wait for a machine, its start, its deadline), and once an
// attempt ended delivers its log, seals its exit record on the Job, with what
// its node telemetry adds up to, and sends it until execution-controller answers
// that it stored it. A
// stored record's Job is deleted after the debugging window. It lists every
// attempt it holds in a snapshot (Snapshot) and keeps the worker's "done up to"
// (attempt.Ledger). What it must remember lives on the Jobs, so a restarted
// worker finds it again (Restore). Only the node telemetry it had taken is lost:
// the next sends of a pod that runs on tell all of it again, and the exit record of
// an attempt whose last send came before the restart, or while no worker ran, goes
// without it.
package attempts

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/clock"
	"github.com/carolsimone/continuo/worker/domain/jobsize"
	"github.com/carolsimone/continuo/worker/domain/policy"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/telemetry"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config holds the owner's clocks; a zero field selects its default.
type Config struct {
	// Check is how often every held attempt is read again, beside the reads
	// a change of its Job or pods triggers. Default 5 seconds.
	Check time.Duration
	// Resend is how often every exit record that waits to be stored is sent
	// again. Default 30 seconds.
	Resend time.Duration
	// JobTTL is how long a Job is kept once its exit record is stored, for
	// debugging (JOB_TTL_SECONDS). Default 30 minutes.
	JobTTL time.Duration
	// Cleanup is how often the Jobs whose window passed are deleted. Default
	// 1 minute.
	Cleanup time.Duration
	// CleanupRate is how many Jobs a second the cleanup deletes at most, so a
	// backlog of Jobs whose window passed takes a bounded share of the
	// Kubernetes client's rate limit. Default 10, a tenth of the worker's
	// default limit of 100 requests a second.
	CleanupRate float64
	// CreateTries is how many times a Job is created, or the worker's Jobs are
	// listed to answer a Claim, before the attempt fails to launch or the
	// Claim waits for the next check, CreateBackoff the first wait between
	// tries, doubled after each. Defaults 3 and 1 second.
	CreateTries   int
	CreateBackoff time.Duration
	// StoreWait is how long an exit record waits for its log and its
	// outputs to be stored before it goes without the ones still missing.
	// Default 2 minutes.
	StoreWait time.Duration
	// DeadlineGrace is how long past the deadline of a Job's pod, or of the Job,
	// the worker waits for Kubernetes to stop it before it deletes the Job
	// itself. Default 60 seconds: Kubernetes gives the pod
	// workerprotocol.PodStopGrace (30 seconds) to exit after the deadline, and
	// the worker waits 30 seconds more.
	DeadlineGrace time.Duration
	// StopPoll is how often acting on a Stop reads the pods of the stopped
	// attempt while it waits for them to finish, and StopWarn how often it
	// logs that it still waits. Defaults 500 milliseconds and 60 seconds.
	StopPoll time.Duration
	StopWarn time.Duration
	// FirstChecksWait is the longest the owner holds the intents that arrive
	// while the first run of the worker's start-up checks goes on. Default 3
	// minutes. StartByMargin before the start-by time of a Run it holds,
	// default 5 seconds, it acts on that Run and every intent held before it,
	// and keeps holding the rest, so a held Run is answered before its
	// start-by time.
	FirstChecksWait time.Duration
	StartByMargin   time.Duration
}

// fenceKeep is how long the worker remembers a run a StopRun stopped, and
// refuses a Run of it with run_fenced: far longer than any Run of the run
// that execution-controller numbered before the StopRun can take to arrive.
const fenceKeep = 24 * time.Hour

func (c Config) withDefaults() Config {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.Check, 5*time.Second)
	def(&c.Resend, 30*time.Second)
	def(&c.JobTTL, 30*time.Minute)
	def(&c.Cleanup, time.Minute)
	def(&c.CreateBackoff, time.Second)
	def(&c.StoreWait, 2*time.Minute)
	def(&c.DeadlineGrace, workerprotocol.PodStopGrace+30*time.Second)
	def(&c.StopWarn, time.Minute)
	def(&c.StopPoll, 500*time.Millisecond)
	def(&c.FirstChecksWait, 3*time.Minute)
	def(&c.StartByMargin, 5*time.Second)
	if c.CreateTries <= 0 {
		c.CreateTries = 3
	}
	if c.CleanupRate <= 0 {
		c.CleanupRate = 10
	}
	return c
}

// outQueue is how many messages wait for the connector; a message that finds
// it full is dropped: what a progress would have told is told at the next
// periodic check (tellNews) or by the attempt's exit record, which is sent
// again until it is stored.
const outQueue = 256

// intentQueue is how many intents wait to be acted on.
const intentQueue = 256

// Owner owns the worker's attempts; see the package documentation.
type Owner struct {
	cfg     Config
	jobs    ports.Jobs
	logs    ports.Logs
	outputs ports.Outputs
	logger  *slog.Logger
	now     func() time.Time
	// clock tells how far the worker's clock is off the database's.
	clock *clock.Gauge
	// rules are the worker's rules a Run's recipe must keep.
	rules rules.Rules
	// policy is the customer's policy file every Run's recipe must also pass.
	policy ports.Policy
	// maxJobSize is the most memory and CPU a team may ask for one of its nodes:
	// while the worker cannot tell it, every new Run is refused not_ready.
	maxJobSize ports.MaxJobSize
	// pause is the customer's pause switch: while it is on, every new Run is
	// refused not_ready.
	pause ports.Pause
	// record writes the local record (local_record.go); logger by default.
	record *slog.Logger
	// refusals counts every Run the owner refuses, by its rule.
	refusals ports.Refusals
	// live follows what the containers of the held attempts print, for the
	// people who watch an attempt live.
	live ports.LiveOutput
	// numbers sends the live numbers of the held attempts, for the same people.
	// mu guards it: a pod can send before Run set it.
	numbers ports.LiveNumbers
	// copies writes the full log of every container of the held attempts
	// into the customer's bucket, and bucket is the check of that bucket,
	// whose failure makes the worker refuse every new Run not_ready.
	copies ports.LogCopies
	bucket ports.Check
	// folder is the check of the worker's file folder, whose failure makes
	// the worker refuse every new Run not_ready.
	folder ports.Check
	// startUp are the worker's start-up checks: a Run is refused not_ready
	// while one keeps the worker from taking work, and the intents wait for
	// the end of their first run.
	startUp ports.StartUpChecks
	// export sends the spans of every attempt of a task whose exit record is stored
	// to the address the tenant set.
	export ports.SpanExport

	intents chan protocol.Intent
	out     chan protocol.Outgoing

	mu     sync.Mutex
	ledger attempt.Ledger
	// held are the attempts whose Job runs, by Job name.
	held map[string]*held
	// unstored are the exit records that wait for execution-controller to
	// store them, by attempt.
	unstored map[string]*unstored
	// takenUpTo is the highest intent number Take queued: execution-controller
	// sends every intent above the worker's "done up to" again after each
	// reconnect, and the intents already queued or acted on are not queued twice.
	takenUpTo uint64
	// claims are the Claims, by attempt, whose answer waits for Kubernetes to
	// list the worker's Jobs or to let it adopt one; each holds "done up to"
	// below its intent number.
	claims map[string]pendingClaim
	// fenced are the runs a StopRun stopped, with when the worker acted on it:
	// a Run of one is refused with run_fenced until fenceKeep passed.
	fenced map[string]time.Time
}

// held is one attempt whose Job the worker follows. Owner.mu guards the
// fields that change while the worker follows it: judged, deleted, deleting,
// facts, told, mainEnd, taken, seenStarted, finishing and sealing.
type held struct {
	name, attempt string
	run           string
	// task names the attempt of a task the Job runs, nil when it runs none.
	task             *protocol.TaskAttempt
	intent           uint64
	createdAt        time.Time
	limits           attempt.Limits
	stopOnStartError bool
	// sizeKey is what the sizes of the Job's containers were looked up by, which
	// the text of a container killed for its memory names.
	sizeKey jobsize.Key
	// inputs are the recipe's inputs, with whether each is optional: a
	// required one the worker refused for its stamp refuses the attempt.
	inputs []recipe.File
	// outputs are the recipe's outputs, which the attempt's exit record says
	// what became of.
	outputs []recipe.File
	// judged is how the worker judged the attempt when it ended it itself,
	// nil until it did.
	judged *attempt.Judged
	// deleted is true once the worker's own Delete of the Job went through:
	// Kubernetes then removes the Job with its pods, so the Job is not
	// deleted again, whatever an older copy of it still shows.
	deleted bool
	// deleting is true while endJudged notes the judgement on the Job and
	// deletes it: a Stop and a check that both find the Job due leave it to
	// the one that came first, so the Job is deleted once.
	deleting bool
	// facts are what the worker knows of the attempt, and told what of them
	// the connector was handed last.
	facts, told facts
	// mainEnd is how the attempt's main container ended, nil until a read showed
	// it. The exit record tells it when the read that shows the attempt ended
	// shows no pod: Kubernetes deletes the pod of a Job at the Job's deadline
	// before it marks the Job failed. It lives in memory only: a restarted worker
	// knows what Kubernetes still shows.
	mainEnd *attempt.ContainerEnd
	// taken is what the attempt's pod sent to the telemetry port. It lives in
	// memory only: after a restart the worker has what the pod sends from then
	// on.
	taken telemetry.Taken
	// seenStarted is true once a read showed a container of the attempt
	// started. The machine timeout and the start timeout no longer apply then,
	// even to a read that shows no pod: Kubernetes deletes the pods of a Job at
	// the Job's deadline before it marks the Job failed. It lives in memory only:
	// a restarted worker starts with it false.
	seenStarted bool
	// finishing is true while the attempt's log is delivered and its record
	// sealed.
	finishing bool
	// sealing is true once the attempt's record has taken what the pod sent, so a
	// later send would be in no record. When sealing fails it is false again: the
	// next record takes what came until then.
	sealing bool
}

// heldOf returns the attempt the worker follows for the Job j describes, which it
// found.
func heldOf(j ports.HeldJob) *held {
	return &held{name: j.Name, attempt: j.Attempt, run: j.Run, task: j.Task, intent: j.Intent, createdAt: j.CreatedAt,
		limits:           j.Limits,
		stopOnStartError: j.StopOnStartError, sizeKey: j.SizeKey, inputs: j.Inputs, outputs: j.Outputs,
		judged: j.Judged, facts: facts{telemetry: telemetryOf(j)}, taken: telemetry.Resumed()}
}

// unstored is an exit record waiting to be stored; job is the Job it is
// sealed on, empty for a record with no Job (a Run that got none, or a Claim or
// a StopRun of an attempt the worker holds nothing of). task names the attempt of a
// task the record is of, nil when it is of none or its spans were exported already.
type unstored struct {
	record attempt.Record
	job    string
	task   *protocol.TaskAttempt
}

// Option changes how New builds an Owner.
type Option func(*Owner)

// WithClock reads, before each Run, how far the worker's clock is off the
// database's from gauge, which the connector notes each heartbeat on. Without
// it the owner reads its own gauge, which no heartbeat moves, so its clock is
// never off.
func WithClock(gauge *clock.Gauge) Option { return func(o *Owner) { o.clock = gauge } }

// WithRules checks the recipe of every Run of an attempt whose Job the owner
// neither follows nor holds a sealed record of against r (rules.Rules.Check):
// one that breaks a rule is refused with that rule. Without it the owner holds
// the zero Rules, which allow no image and no deadline, so it refuses every
// such Run.
func WithRules(r rules.Rules) Option { return func(o *Owner) { o.rules = r } }

// WithPolicy checks the recipe of every Run that WithRules checks against the
// customer's policy file p holds (rules.Rules.Policy): one that breaks it is
// refused with policy_refused, and while p holds no file every such Run is
// refused with not_ready. Without it the owner holds no policy file, so it
// refuses every such Run not_ready.
func WithPolicy(p ports.Policy) Option { return func(o *Owner) { o.policy = p } }

// WithMaxJobSize refuses every Run that is not sent again whose node asks for more
// than m allows its project (rules.Rules.Check, job_size_over_maximum), and,
// while the worker cannot tell the maximum, every such Run as not_ready, naming
// the check. Without it no size is over the maximum.
func WithMaxJobSize(m ports.MaxJobSize) Option { return func(o *Owner) { o.maxJobSize = m } }

// WithPause refuses every Run that is not sent again as not_ready, naming the
// pause, while p says the customer paused the worker or the worker cannot
// tell whether they did. The Jobs the owner follows run on, and Stops,
// StopRuns and Claims are acted on as usual. Without it the owner is never
// paused.
func WithPause(p ports.Pause) Option { return func(o *Owner) { o.pause = p } }

// WithRecord writes the local record (local_record.go), the line of every
// recipe received and every decision taken on one, with l, each line at its
// own level, from Info to Error. Without it the owner writes the record with
// its own logger.
func WithRecord(l *slog.Logger) Option { return func(o *Owner) { o.record = l } }

// WithLogCopies writes the full log of every container of the attempts into
// the customer's bucket through c, and names the attempt's log there on its
// exit record. Without it no record names a log in the customer's bucket.
func WithLogCopies(c ports.LogCopies) Option { return func(o *Owner) { o.copies = c } }

// WithBucketCheck refuses every Run that is not sent again as not_ready,
// naming the check and its problem, while check fails (start-up check 6:
// the customer's bucket cannot be written).
func WithBucketCheck(check ports.Check) Option { return func(o *Owner) { o.bucket = check } }

// WithFileFolderCheck refuses every Run that is not sent again as not_ready,
// naming the check and its problem, while check fails (file_folder: the
// worker's file folder is nearly full, or cannot be measured).
func WithFileFolderCheck(check ports.Check) Option { return func(o *Owner) { o.folder = check } }

// WithStartUpChecks refuses every Run that is not sent again as not_ready,
// naming the check and its problem, while a start-up check keeps the worker
// from taking work (checks.Judge), and holds the intents that arrive before
// the first run of the checks ended, at most Config.FirstChecksWait, so a
// worker that just started fails no Run while it checks its setup. Without it
// the owner has no start-up check.
func WithStartUpChecks(c ports.StartUpChecks) Option { return func(o *Owner) { o.startUp = c } }

// WithSpanExport hands e every attempt of a task whose exit record
// execution-controller stored (node telemetry export). Without it no attempt is
// exported.
func WithSpanExport(e ports.SpanExport) Option { return func(o *Owner) { o.export = e } }

// WithRefusals counts on r every Run the owner refuses, by its rule.
func WithRefusals(r ports.Refusals) Option { return func(o *Owner) { o.refusals = r } }

// New returns an Owner; call Restore, then Run.
func New(cfg Config, jobs ports.Jobs, logger *slog.Logger, opts ...Option) *Owner {
	o := &Owner{cfg: cfg.withDefaults(), jobs: jobs, logger: logger, record: logger, now: time.Now, clock: &clock.Gauge{}, refusals: noRefusals{}, policy: noPolicy{}, maxJobSize: noMaxJobSize{}, pause: notPaused{}, live: noLiveOutput{}, numbers: noLiveNumbers{},
		copies: noLogCopies{}, bucket: noCheck{pkgmodel.WorkerCheckLogBucket}, folder: noCheck{pkgmodel.WorkerCheckFileFolder}, startUp: noStartUpChecks{}, export: noSpanExport{},
		intents: make(chan protocol.Intent, intentQueue), out: make(chan protocol.Outgoing, outQueue),
		held: map[string]*held{}, unstored: map[string]*unstored{}, claims: map[string]pendingClaim{}, fenced: map[string]time.Time{}}
	for _, opt := range opts {
		opt(o)
	}
	return o
}

var (
	_ ports.Attempts         = (*Owner)(nil)
	_ ports.AttemptTelemetry = (*Owner)(nil)
)

// noLiveOutput is the live output of an owner given none: it sends nothing.
type noLiveOutput struct{}

func (noLiveOutput) Seen(context.Context, string, attempt.Observation) {}
func (noLiveOutput) Release(string)                                    {}

// noLiveNumbers is the live numbers of an owner given none: it sends nothing.
type noLiveNumbers struct{}

func (noLiveNumbers) Told(string, pkgmodel.LiveNumbers) {}
func (noLiveNumbers) Release(string)                    {}

// noPolicy is the policy port of an owner given none: it holds no file.
type noPolicy struct{}

func (noPolicy) Current() (policy.File, error) {
	return policy.File{}, &ports.PolicyError{Source: "none given to the worker", Err: errors.New("the worker was given no policy file")}
}

func (noPolicy) Changed() <-chan struct{} { return nil }

// noMaxJobSize is the maximum Job size of an owner given none: it bounds nothing.
type noMaxJobSize struct{}

func (noMaxJobSize) Current() (pkgmodel.MaxJobSizes, error) { return pkgmodel.MaxJobSizes{}, nil }
func (noMaxJobSize) Changed() <-chan struct{}               { return nil }

// notPaused is the pause switch of an owner given none: it is never on.
type notPaused struct{}

func (notPaused) Paused() error            { return nil }
func (notPaused) Changed() <-chan struct{} { return nil }

// noLogCopies is the bucket logs service of an owner given none: it follows
// no log, so its records carry nothing of any log.
type noLogCopies struct{}

func (noLogCopies) Seen(context.Context, string, string, attempt.Observation) {}
func (noLogCopies) Copied(context.Context, string, string) ports.FullLog      { return ports.FullLog{} }
func (noLogCopies) Passed(context.Context, string, string) ports.FullLog      { return ports.FullLog{} }

func (noLogCopies) PassOver(context.Context, string, string, string, io.Reader) ports.FullLog {
	return ports.FullLog{}
}
func (noLogCopies) Release(string) {}

func (noLogCopies) OpenFailedCopy(string, string) (io.ReadCloser, error) {
	return nil, ports.ErrLogNotFound
}

// noCheck is a check an owner was given none of, the bucket check or the
// file folder check: it always passes.
type noCheck struct{ check pkgmodel.WorkerCheck }

func (c noCheck) Result() checks.Result  { return checks.Pass(c.check, time.Time{}) }
func (noCheck) Changed() <-chan struct{} { return nil }
func (noCheck) RunAgain()                {}

// noStartUpChecks are the start-up checks of an owner given none: there is
// no check to pass or to wait for.
type noStartUpChecks struct{}

// ranAlready is closed: a first run that is over.
var ranAlready = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

func (noStartUpChecks) Board() checks.Board       { return checks.ProvenBoard() }
func (noStartUpChecks) Changed() <-chan struct{}  { return nil }
func (noStartUpChecks) FirstRun() <-chan struct{} { return ranAlready }
func (noStartUpChecks) RunAgain()                 {}

// noSpanExport is the span export of an owner given none: it sends nothing.
type noSpanExport struct{}

func (noSpanExport) Stored(protocol.TaskAttempt, attempt.Record, time.Time) {}

// noRefusals counts nothing.
type noRefusals struct{}

func (noRefusals) Refused(pkgmodel.WorkerRefusal) {}

// Restore reads the Jobs the worker created or adopted: a Job whose exit
// record is sealed and not stored has it sent again, and one with no record is
// followed again, with what the worker judged of it before it was deleted.
func (o *Owner) Restore(ctx context.Context) error {
	jobs, err := o.jobs.List(ctx)
	if err != nil {
		return fmt.Errorf("list the worker's Jobs: %w", err)
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, j := range jobs {
		switch {
		case j.Sealed != nil && j.StoredAt == nil:
			o.unstored[j.Attempt] = sealedOn(j)
		case j.Sealed == nil:
			o.held[j.Name] = heldOf(j)
			o.record.Info("Found a Job of the worker's at start; the worker follows it", "event", eventJobFound,
				"number", j.Intent, "attempt", j.Attempt, "job_name", j.Name)
		}
	}
	o.logger.Info("Found the worker's Jobs", "followed", len(o.held), "records_to_send", len(o.unstored))
	return nil
}

// Run acts on intents, follows the held attempts, delivers their logs
// through logs and hands their outputs over through outputs, hands live every
// read of a held attempt's Job and numbers what its pod sends (KeepTelemetry),
// and releases the attempt in both once its exit record is sealed, sends again
// the records that wait to be stored and, beside them, deletes the Jobs whose
// window passed, until ctx ends. With nil outputs an attempt's outputs are
// missing; with nil live no live output is sent, and with nil numbers no live
// numbers.
func (o *Owner) Run(ctx context.Context, logs ports.Logs, outputs ports.Outputs, live ports.LiveOutput, numbers ports.LiveNumbers) {
	o.logs, o.outputs = logs, outputs
	if live != nil {
		o.live = live
	}
	if numbers != nil {
		o.mu.Lock()
		o.numbers = numbers
		o.mu.Unlock()
	}
	go o.actOnIntents(ctx)
	go o.sweep(ctx)
	check := time.NewTicker(o.cfg.Check)
	defer check.Stop()
	resend := time.NewTicker(o.cfg.Resend)
	defer resend.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case name := <-o.jobs.Changes():
			o.check(ctx, name, false)
		case <-check.C:
			for _, name := range o.heldNames() {
				o.check(ctx, name, true)
			}
			o.answerPendingClaims(ctx)
		case <-resend.C:
			o.resend()
		}
	}
}

// sweep runs the cleanup every Cleanup until ctx ends. It runs beside the loop
// that notices each Job's end, so a cleanup that waits on its deletes, such as
// one with a backlog of Jobs after the worker was down, holds up no attempt's
// end. A cleanup that outlasts Cleanup is followed by the next tick's at once,
// and the rate of its deletes holds from one cleanup to the next.
func (o *Owner) sweep(ctx context.Context) {
	tick := time.NewTicker(o.cfg.Cleanup)
	defer tick.Stop()
	var next time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			next = o.cleanup(ctx, next)
		}
	}
}

// DoneUpTo is the worker's "done up to" (attempt.Ledger.DoneUpTo).
func (o *Owner) DoneUpTo() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.ledger.DoneUpTo()
}

// Welcomed takes the "done up to" execution-controller saved, which a new
// worker pod learns in Welcome.
func (o *Owner) Welcomed(saved uint64) {
	o.mu.Lock()
	o.ledger.Welcomed(saved)
	o.mu.Unlock()
}

// Take queues an intent to act on in number order; it waits while the queue
// is full. An intent that is queued or acted on already (execution-controller
// sends it again after a reconnect) is not queued twice, so a Stop that waits
// for its pods for long cannot fill the queue with repeats and keep the
// connector from answering heartbeats.
func (o *Owner) Take(ctx context.Context, in protocol.Intent) error {
	o.mu.Lock()
	if in.Number <= o.takenUpTo || !o.ledger.Due(in.Number) {
		o.mu.Unlock()
		o.logger.Debug("Intent already taken", "number", in.Number)
		return nil
	}
	o.takenUpTo = in.Number
	o.mu.Unlock()
	select {
	case o.intents <- in:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Out receives the messages to send.
func (o *Owner) Out() <-chan protocol.Outgoing { return o.out }

// Stored takes execution-controller's answer that it stored an attempt's exit
// record: the record is no longer sent, an intent answered with records that
// have no Job no longer holds "done up to" back once every one of them is
// stored (a StopRun answers each attempt it names that the worker holds
// nothing of), the attempt of a task goes to node telemetry export, and a Job is
// noted stored, to be deleted once the debugging window passed.
func (o *Owner) Stored(es protocol.ExitStored) {
	now := o.now()
	o.mu.Lock()
	u, ok := o.unstored[es.Attempt]
	if ok {
		delete(o.unstored, es.Attempt)
		if u.job == "" && !o.sharesIntentLocked(u) {
			o.ledger.Settled(u.record.Intent)
		}
	}
	o.mu.Unlock()
	if !ok {
		return
	}
	if u.task != nil {
		rec := u.record
		rec.ClockOffset = cmp.Or(rec.ClockOffset, o.clock.Read())
		o.export.Stored(*u.task, rec, now)
	}
	if u.job == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := o.jobs.MarkStored(ctx, u.job, now); err != nil {
		o.logger.Warn("Noting the stored exit record on its Job failed; the Job is kept until Kubernetes' own time-to-live",
			"job_name", u.job, "error", err)
	}
}

// emit hands m to the connector, or drops it when the queue is full.
func (o *Owner) emit(m protocol.Outgoing) {
	select {
	case o.out <- m:
	default:
		o.logger.Warn("The send queue is full; a message waits for its next sending")
	}
}

func (o *Owner) actOnIntents(ctx context.Context) {
	o.holdUntilChecked(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case in := <-o.intents:
			// A stopping worker acts on no queued intent: an answer could
			// carry a "done up to" past an intent whose creation the stop
			// cut, which execution-controller would then never send again.
			if ctx.Err() != nil {
				return
			}
			o.act(ctx, in)
		}
	}
}

// holdUntilChecked takes the intents that arrive until the first run of the
// worker's start-up checks ended, then acts on them, in the order taken: a Run
// that arrives while a worker that just started checks its setup waits for
// the checks' results instead of being refused not_ready. It holds them at
// most Config.FirstChecksWait. A Run held whose start-by time comes within
// StartByMargin is answered before it: the owner acts on that Run and every
// intent taken before it, in number order, refusing the Run not_ready, naming
// the check that has not ended, while the checks still run, and holds the
// rest. Taking intents while the checks run keeps the queue free, so the
// connector does not wait on it; while it acts on held intents it takes none,
// as when it acts on any intent. It acts on nothing once ctx ended.
func (o *Owner) holdUntilChecked(ctx context.Context) {
	first := o.startUp.FirstRun()
	select {
	case <-first:
		return
	default:
	}
	o.logger.Info("Holding intents until the first run of the start-up checks ends", "at_most", o.cfg.FirstChecksWait.String())
	until := o.now().Add(o.cfg.FirstChecksWait)
	var held []protocol.Intent
	actOn := func(intents []protocol.Intent) {
		for _, in := range intents {
			if ctx.Err() != nil {
				return
			}
			o.act(ctx, in)
		}
	}
	for {
		urgent, answerBy := o.mostUrgentRun(held)
		wait := until
		if urgent >= 0 && answerBy.Before(wait) {
			wait = answerBy
		}
		timer := time.NewTimer(max(wait.Sub(o.now()), 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-first:
			timer.Stop()
			actOn(held)
			return
		case <-timer.C:
			if urgent >= 0 && wait.Equal(answerBy) {
				o.logger.Info("A held Run's start-by time comes; acting on it and the intents before it", "number", held[urgent].Number)
				actOn(held[:urgent+1])
				held = held[urgent+1:]
				continue
			}
			o.logger.Warn("The first run of the start-up checks has not ended; acting on the intents held", "held", len(held))
			actOn(held)
			return
		case in := <-o.intents:
			timer.Stop()
			held = append(held, in)
		}
	}
}

// mostUrgentRun returns the position in held of the Run whose start-by time
// comes first, and the time by which it must be answered (StartByMargin before
// its start-by time); -1 when held holds no Run with a start-by time.
func (o *Owner) mostUrgentRun(held []protocol.Intent) (int, time.Time) {
	at, by := -1, time.Time{}
	for i, in := range held {
		if in.Run == nil || in.Run.StartBy.IsZero() {
			continue
		}
		if answerBy := in.Run.StartBy.Add(-o.cfg.StartByMargin); at < 0 || answerBy.Before(by) {
			at, by = i, answerBy
		}
	}
	return at, by
}

// act acts on one intent, unless the worker acted on it already.
func (o *Owner) act(ctx context.Context, in protocol.Intent) {
	o.mu.Lock()
	due := o.ledger.Due(in.Number)
	o.mu.Unlock()
	if !due {
		o.logger.Debug("Intent already acted on", "number", in.Number)
		return
	}
	switch {
	case in.Run != nil:
		o.run(ctx, in.Number, in.Run)
	case in.Stop != nil:
		o.stop(ctx, in.Number, in.Stop.Attempt)
	case in.StopRun != nil:
		o.stopRun(ctx, in.Number, in.StopRun.Run, in.StopRun.Attempts)
	case in.Claim != nil:
		o.claim(ctx, in.Number, in.Claim.Attempt, in.Claim.Adoptable)
	default:
		o.acted(in.Number)
		o.logger.Warn("Intent asks for no kind of work this worker knows", "number", in.Number)
	}
}

// run acts on the Run intent number. A Run sent again is answered first, as
// before and whatever it carries: one whose attempt already has a sealed
// record has the record sent again, and one of the attempt whose Job the
// worker follows is reported accepted and creates no Job, even once that Job
// is gone from Kubernetes. Any other Run of a run a StopRun stopped is refused
// with run_fenced; one that arrives while the customer paused the worker,
// with not_ready naming the pause; one that arrives while the worker's clock
// is more than workerprotocol.ClockOffsetLimit off the database's, with
// clock_off, since the worker cannot judge its start-by time; one that
// arrives while another check keeps the worker from work, with not_ready
// naming it; one that arrives after its start-by time, by the worker's own
// clock, with start_by_passed; and one whose recipe the worker cannot follow
// or that breaks one of its rules, with the rule: none creates a Job, and no
// creation try starts after the start-by time (create). A Run of another
// attempt that names a Job the worker holds is name_taken, with no creation
// try. A Run whose creation the worker's stop cuts is left unanswered, to be
// sent again to the restarted worker.
func (o *Owner) run(ctx context.Context, number uint64, run *protocol.Run) {
	recordLog := o.record.With("number", number, "attempt", run.Attempt, "job_name", run.Recipe.Job.Name)
	recordLog.Info("Recipe received", "event", eventRecipeReceived, "recipe_digest", recipeDigest(run.Recipe),
		"project", run.Recipe.Job.Project, "containers", containerLines(run.Recipe))
	runID := run.Recipe.Job.Labels[recipe.RunLabel]
	o.mu.Lock()
	_, fenced := o.fenced[runID]
	h, holds := o.held[run.Recipe.Job.Name]
	followed := holds && h.attempt == run.Attempt
	_, sealed := o.unstored[run.Attempt]
	o.mu.Unlock()
	// A Run sent again for an attempt whose record the worker sealed, or whose
	// Job it follows, is answered as before, whatever it now carries: no
	// check, rule or creation adds a record that would take the place of the
	// attempt's own, and the worker asks Kubernetes nothing for it. The worker
	// judges the Job it follows, there or gone, as any other.
	switch {
	case sealed:
		recordLog.Info("A Run sent again; the attempt's sealed record is sent again", "event", eventRunSentAgain, "answer", answerRecord)
		o.acted(number)
		o.resend()
		return
	case followed:
		recordLog.Info("A Run sent again; the Job the worker follows is reported accepted", "event", eventRunSentAgain, "answer", answerAccepted)
		o.acted(number)
		o.reportHeld(h, number)
		return
	}
	if fenced && runID != "" {
		recordLog.Warn("Refusing a Run of a run that was stopped", "event", eventRecipeRefused, "rule", pkgmodel.WorkerRefusalRunFenced, "run", runID)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalRunFenced, PlatformText: "run " + runID + " was stopped before this Run reached the worker"})
		return
	}
	// The customer's pause is named before the clock and every other check,
	// as the connector names it first (checks.Judge): the customer decided
	// that the worker takes no new Run.
	pause := checks.Pause(o.pause.Paused())
	if !pause.Passed {
		o.refuseNotReady(recordLog, number, run, pause)
		return
	}
	if reading := o.clock.Read(); reading.Off() {
		recordLog.Warn("Refusing a Run while the worker's clock is off", "event", eventRecipeRefused, "rule", pkgmodel.WorkerRefusalClockOff, "clock", reading.String())
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalClockOff, PlatformText: clock.Refusal(reading)})
		return
	}
	file, missing := o.policy.Current()
	most, untold := o.maxJobSize.Current()
	// The connector reports the same judgement (checks.Judge names the check
	// checks.Blocker names), with the pause first and the clock last, which are
	// refused above: while the worker is not paused and its clock is within its
	// limit, a not_ready refusal names the check the worker reports failed.
	if blocker, blocked := checks.Blocker(o.startUp.Board(), o.bucket.Result(), o.folder.Result(), checks.PolicyFile(missing), checks.MaxJobSize(untold)); blocked {
		o.refuseNotReady(recordLog, number, run, blocker)
		return
	}
	if now := o.now(); !run.StartBy.IsZero() && now.After(run.StartBy) {
		recordLog.Warn("Refusing a Run that arrived after its start-by time", "event", eventRecipeRefused, "rule", pkgmodel.WorkerRefusalStartByPassed,
			"start_by", run.StartBy, "late_by", now.Sub(run.StartBy))
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalStartByPassed, PlatformText: fmt.Sprintf(
				"the Run reached the worker %s after its start-by time %s", now.Sub(run.StartBy).Round(time.Second), run.StartBy.UTC().Format(time.RFC3339))})
		return
	}
	if err := run.Recipe.Check(); err != nil {
		recordLog.Warn("Refusing a recipe the worker cannot follow", "event", eventRecipeRefused, "rule", pkgmodel.WorkerRefusalRecipeUnsupported, "error", err)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalRecipeUnsupported, PlatformText: err.Error()})
		return
	}
	// The rules judge every recipe the worker may create a Job from; a Run of
	// another attempt that names a Job the worker holds is judged like any
	// other.
	if refusal, refused := o.rules.Check(run.Recipe, most); refused {
		recordLog.Warn("Refusing a recipe that breaks a rule of the worker", "event", eventRecipeRefused, "rule", refusal.Rule, "reason", refusal.Text)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: refusal.Rule, PlatformText: refusal.Sentence()})
		return
	}
	if refusal, refused := o.rules.Policy(run.Recipe, file); refused {
		recordLog.Warn("Refusing a recipe that breaks the customer's policy file", "event", eventRecipeRefused, "rule", refusal.Rule, "reason", refusal.Text)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: refusal.Rule, PlatformText: refusal.Sentence()})
		return
	}
	recordLog.Info("Recipe accepted", "event", eventRecipeAccepted)
	// A name the worker holds for another attempt is taken, even while that
	// attempt's Job is gone and the worker has not let go of it yet: a Job
	// created now would be one the worker does not follow.
	var created ports.HeldJob
	var adopted bool
	var err error
	if holds {
		err = fmt.Errorf("%w: the worker holds Job %s for attempt %s", ports.ErrNameTaken, run.Recipe.Job.Name, h.attempt)
	} else {
		created, adopted, err = o.create(ctx, run, number)
	}
	jobCreatedAt := o.now()
	if adopted {
		// The worker did not see the call return that created this Job.
		jobCreatedAt = created.CreatedAt
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		// The worker is stopping: the creation was cut, not refused on every
		// try, so the Run is left unanswered and execution-controller sends it
		// again to the restarted worker. Kubernetes may have saved the Job of
		// a try the stop cut; the restarted worker then follows it.
		recordLog.Warn("The worker stops during the Job's creation; Kubernetes may have saved the Job", "event", eventJobCreationCut)
		return
	}
	switch {
	case errors.Is(err, ports.ErrNameTaken):
		recordLog.Warn("The Job name is another task's or attempt's; no Job is created", "event", eventJobNotCreated,
			"why", pkgmodel.WorkerEndingNameTaken, "error", err)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingNameTaken, PlatformText: err.Error()})
		return
	case errors.Is(err, errStartByPassed):
		recordLog.Warn("The Run's start-by time passed before a creation try; no Job is created", "event", eventRecipeRefused,
			"rule", pkgmodel.WorkerRefusalStartByPassed, "start_by", run.StartBy)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalStartByPassed, PlatformText: fmt.Sprintf(
				"the Run's start-by time %s passed before its Job could be created", run.StartBy.UTC().Format(time.RFC3339))})
		return
	case err != nil:
		recordLog.Error("Kubernetes refused the Job on every try", "event", eventJobNotCreated, "why", pkgmodel.WorkerEndingLaunchFailed,
			"tries", o.cfg.CreateTries, "error", err)
		o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingLaunchFailed, PlatformText: err.Error()})
		return
	}
	recordLog.Info("Job created", "event", eventJobCreated, "adopted", adopted)
	j := run.Recipe.Job
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ledger.Acted(number)
	h, ok := o.held[j.Name]
	if !ok {
		h = &held{name: j.Name, attempt: run.Attempt, run: runID, task: run.TaskAttempt, intent: number, createdAt: created.CreatedAt,
			limits: attempt.LimitsOf(j), stopOnStartError: j.StopOnStartError, sizeKey: jobsize.KeyOf(j), inputs: run.Recipe.Inputs, outputs: run.Recipe.Outputs,
			facts: facts{telemetry: attempt.Telemetry{JobCreatedAt: jobCreatedAt, MemoryLimitBytes: created.MemoryLimitBytes}}}
		o.held[j.Name] = h
	}
	// Told in the step that starts to follow the attempt: a periodic check in
	// between would tell it as well.
	o.tell(h, number, o.ledger.DoneUpTo())
}

// acted records that the worker acted on intent n.
func (o *Owner) acted(n uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ledger.Acted(n)
}

// errStartByPassed is create's error once the Run's start-by time passed
// before a creation try could start.
var errStartByPassed = errors.New("the Run's start-by time passed before its Job could be created")

// create creates the Run's Job, trying again with a growing wait while
// Kubernetes refuses it, CreateTries times in all, and returns the Job as
// Kubernetes holds it: an adopted Job's wait for a machine counts from its own
// creation.
// It runs only for an attempt the worker does not follow yet: no try starts
// after the Run's start-by time (errStartByPassed); a Job an earlier failed
// try left in Kubernetes is adopted instead (savedByAFailedTry). The start-by
// time never cuts a try already under way: Kubernetes might still save a Job
// whose request the worker gave up on, and nothing would delete it; only the
// worker's stop cuts one (ctx), and the restarted worker follows the Job such
// a try may have left. A Job a try creates after the start-by time is
// accepted, or, when execution-controller already failed
// the attempt unanswered, deleted by the Stop it wrote, which reaches the
// worker before the retry's Run.
func (o *Owner) create(ctx context.Context, run *protocol.Run, number uint64) (ports.HeldJob, bool, error) {
	wait := o.cfg.CreateBackoff
	bounded := !run.StartBy.IsZero()
	var err error
	for try := 1; try <= o.cfg.CreateTries; try++ {
		if bounded && o.now().After(run.StartBy) {
			if try > 1 {
				return o.savedByAFailedTry(ctx, run)
			}
			return ports.HeldJob{}, false, errStartByPassed
		}
		created, adopted, createErr := o.jobs.Create(ctx, run.Attempt, number, run.Recipe, run.TaskAttempt)
		err = createErr
		if err == nil || errors.Is(err, ports.ErrNameTaken) {
			return created, adopted, err
		}
		if try < o.cfg.CreateTries {
			o.logger.Warn("Creating the Job failed; trying again", "job_name", run.Recipe.Job.Name, "try", try, "error", err)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return ports.HeldJob{}, false, ctx.Err()
			}
			wait *= 2
		}
	}
	return ports.HeldJob{}, false, err
}

// savedByAFailedTry returns the Job of the Run's attempt that a failed try may
// have left in Kubernetes (the try failed though Kubernetes saved the Job), as
// adopted, listing the worker's Jobs until Kubernetes answers; it returns
// errStartByPassed when there is none. The next try would have adopted such a
// Job, so the Run is not refused beside it.
func (o *Owner) savedByAFailedTry(ctx context.Context, run *protocol.Run) (ports.HeldJob, bool, error) {
	jobs, ok := o.listUntilAnswered(ctx, o.logger.With("attempt", run.Attempt))
	if !ok {
		return ports.HeldJob{}, false, ctx.Err()
	}
	for _, j := range jobs {
		if j.Attempt == run.Attempt && j.Name == run.Recipe.Job.Name {
			return j, true, nil
		}
	}
	return ports.HeldJob{}, false, errStartByPassed
}

// noJob answers, with rec, a Run the worker acted on without creating a
// Job, or a Claim of an attempt it knows nothing of (noJobs). task names the
// attempt of a task the Run is of, nil when it is of none and for a Claim.
func (o *Owner) noJob(task *protocol.TaskAttempt, rec attempt.Record) {
	o.noJobs(task, []attempt.Record{rec})
}

// refuseNotReady answers run, the Run of intent number, with a record refused
// not_ready, naming the check r that keeps the worker from work, and writes the
// refusal in the local record through recordLog.
func (o *Owner) refuseNotReady(recordLog *slog.Logger, number uint64, run *protocol.Run, r checks.Result) {
	recordLog.Warn("Refusing a Run while one of the worker's checks keeps it from taking work", "event", eventRecipeRefused,
		"rule", pkgmodel.WorkerRefusalNotReady, "check", string(r.Check), "problem", r.Problem)
	o.noJob(run.TaskAttempt, attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
		Refusal: pkgmodel.WorkerRefusalNotReady, PlatformText: checks.RefusalText(r)})
}

// noJobs answers, with recs, intents the worker acted on without creating a
// Job: a Run that got none, a Claim of an attempt it knows nothing of, or the
// attempts a StopRun names that it holds nothing of. Each record, carrying
// "done up to", waits to be stored and is sent until it is. Every record is
// registered before any is sent, so a record does not carry its intent's
// number as its "done up to" while another record of the same intent waits.
// task names the attempt of a task the only record is of, if it is of one.
func (o *Owner) noJobs(task *protocol.TaskAttempt, recs []attempt.Record) {
	for _, rec := range recs {
		if rec.Ending == pkgmodel.WorkerEndingRefused {
			o.refusals.Refused(rec.Refusal)
		}
	}
	o.mu.Lock()
	for _, rec := range recs {
		o.ledger.Pending(rec.Intent)
		o.unstored[rec.Attempt] = &unstored{record: rec.Bounded(), task: task}
	}
	out := make([]protocol.Exit, 0, len(recs))
	for _, rec := range recs {
		out = append(out, o.toSendLocked(o.unstored[rec.Attempt]))
	}
	o.mu.Unlock()
	for i := range out {
		o.emit(protocol.Outgoing{Exit: &out[i]})
	}
}

// heldAttempt returns the attempt att the worker follows, nil when it
// follows none; the caller holds o.mu.
func (o *Owner) heldAttempt(att string) *held {
	for _, h := range o.held {
		if h.attempt == att {
			return h
		}
	}
	return nil
}

// toSendLocked returns the record u holds as it is sent now, its moments in
// continuo's server time by the clock it was sealed with or, when that was not
// measured then, by the worker's clock now. A record with no Job carries the
// "done up to" of now, which covers its own intent only when no other record with
// no Job of that intent waits to be stored (a StopRun answers several attempts).
// The caller holds o.mu.
func (o *Owner) toSendLocked(u *unstored) protocol.Exit {
	if u.job == "" {
		if o.sharesIntentLocked(u) {
			u.record.DoneUpTo = o.ledger.DoneUpTo()
		} else {
			u.record.DoneUpTo = o.ledger.DoneUpToWith(u.record.Intent)
		}
		u.record = u.record.Sealed()
	}
	sent := u.record
	sent.Telemetry = sent.Telemetry.InServerTime(cmp.Or(sent.ClockOffset, o.clock.Read()))
	return protocol.Exit{Record: sent}
}

// sharesIntentLocked reports whether another record with no Job of u's
// intent waits to be stored, u itself left out whether or not it is still
// listed. The caller holds o.mu.
func (o *Owner) sharesIntentLocked(u *unstored) bool {
	for _, other := range o.unstored {
		if other != u && other.job == "" && other.record.Intent == u.record.Intent {
			return true
		}
	}
	return false
}

// resend sends every record that waits to be stored.
func (o *Owner) resend() {
	o.mu.Lock()
	records := make([]protocol.Exit, 0, len(o.unstored))
	for _, u := range o.unstored {
		records = append(records, o.toSendLocked(u))
	}
	o.mu.Unlock()
	for i := range records {
		o.emit(protocol.Outgoing{Exit: &records[i]})
	}
}

// resendAttempt sends the record of attempt att, when it waits to be stored.
func (o *Owner) resendAttempt(att string) {
	o.mu.Lock()
	u, ok := o.unstored[att]
	var rec protocol.Exit
	if ok {
		rec = o.toSendLocked(u)
	}
	o.mu.Unlock()
	if ok {
		o.emit(protocol.Outgoing{Exit: &rec})
	}
}

func (o *Owner) heldNames() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	names := make([]string, 0, len(o.held))
	for name := range o.held {
		names = append(names, name)
	}
	return names
}

// check reads a held attempt's Job and pods from the watch's copy: it tells
// what is new of the attempt (tellNews), ends an attempt that cannot start or
// one of whose time limits passed (attempt.Limits.Passed) by deleting its Job,
// deletes the Job of an attempt it judged until its Delete went
// through (ensureDeleted, on a live read), and finishes one that ended. When
// the copy shows an attempt to end, one that ended or a judged Job to delete,
// it reads the Job live first and acts on what that read shows, since deleting
// the Job and sealing the record cannot be undone, and the copy may lag
// Kubernetes. Of an attempt it finishes, which can wait minutes for its log, it
// only tells what it took from its telemetry process since. periodic is true for
// the check of every held attempt every Config.Check, and false for one a change
// of the Job or its pod called for.
func (o *Owner) check(ctx context.Context, name string, periodic bool) {
	o.mu.Lock()
	h, ok := o.held[name]
	if ok && h.finishing {
		o.tellNews(h, periodic)
	}
	if !ok || h.finishing {
		o.mu.Unlock()
		return
	}
	judged := h.judged
	o.mu.Unlock()
	// One time for both judgements, so the attempt is judged to end only on
	// what the live read shows, never on a later look at the copy.
	now := o.now()
	obs, err := o.observe(ctx, h, o.jobs.Observe)
	if err != nil {
		o.logger.Warn("Reading the Job failed; read again at the next check", "job_name", name, "error", err)
		return
	}
	wouldEnd := func(obs attempt.Observation) (attempt.Judged, bool) {
		if judged != nil {
			return attempt.Judged{}, false
		}
		return o.judgement(h, obs, now)
	}
	j, ends := wouldEnd(obs)
	live := false
	if ends || obs.Ended() || o.deleteDue(h, obs) {
		if obs, err = o.observe(ctx, h, o.jobs.ObserveLive); err != nil {
			o.logger.Warn("Reading the Job live before ending its attempt failed; read again at the next check", "job_name", name, "error", err)
			return
		}
		live = true
		j, ends = wouldEnd(obs)
	}
	o.live.Seen(ctx, h.attempt, obs)
	o.copies.Seen(ctx, h.attempt, h.name, obs)
	o.mu.Lock()
	o.tellNews(h, periodic)
	o.mu.Unlock()
	if obs.Ended() {
		o.mu.Lock()
		if h.finishing {
			o.mu.Unlock()
			return
		}
		h.finishing = true
		o.mu.Unlock()
		go o.finish(ctx, h, obs)
		return
	}
	if judged != nil {
		if live {
			o.ensureDeleted(ctx, h, obs)
		}
		return
	}
	if ends {
		o.end(ctx, h, j)
	}
}

// judgement returns how the worker judges the attempt h at now when obs, its
// last read, shows that it cannot start (a start error, when its recipe stops
// on one), or when one of its time limits passed (attempt.Limits.Passed); ends
// is false when none holds. What an earlier read showed the attempt to have
// reached counts too: a read that comes after Kubernetes deleted the pod does
// not undo it.
func (o *Owner) judgement(h *held, obs attempt.Observation, now time.Time) (j attempt.Judged, ends bool) {
	if ending, text, stuck := obs.StartError(); stuck && h.stopOnStartError {
		return attempt.Judged{Ending: ending, Text: text}, true
	}
	o.mu.Lock()
	reached := attempt.Reached{HasMachine: h.facts.telemetry.MachineName != "", MachineAt: h.facts.telemetry.PodHasMachineAt, Started: h.seenStarted}
	o.mu.Unlock()
	return h.limits.Passed(obs, reached, h.createdAt, now, o.cfg.DeadlineGrace)
}

// judge records how the worker judged the attempt h, unless it judged it
// already, and returns the judgement that stands.
func (o *Owner) judge(h *held, j attempt.Judged) attempt.Judged {
	o.mu.Lock()
	defer o.mu.Unlock()
	if h.judged == nil {
		bounded := j.Bounded()
		h.judged = &bounded
	}
	return *h.judged
}

// end ends an attempt the worker judged, by deleting its Job with its pods;
// the attempt finishes once they are gone.
func (o *Owner) end(ctx context.Context, h *held, j attempt.Judged) {
	judged := o.judge(h, j)
	o.logger.Warn("Ending an attempt that cannot run; its Job is deleted", "job_name", h.name, "ending", judged.Ending, "text", judged.Text)
	o.endJudged(ctx, h, judged)
}

// endJudged notes the judgement on the Job, then deletes the Job. Nothing is
// deleted while the note cannot be written, so a restarted worker ends the
// attempt with what it reads there; both are tried again at the next check
// while a live read shows the Job due (ensureDeleted). It does nothing while
// another call deletes the Job (deleting) or once the Job was deleted, so the
// Job is deleted, and its job_deleted line written, once.
func (o *Owner) endJudged(ctx context.Context, h *held, judged attempt.Judged) {
	o.mu.Lock()
	if h.deleting || h.deleted {
		o.mu.Unlock()
		return
	}
	h.deleting = true
	o.mu.Unlock()
	deleted := false
	defer func() {
		o.mu.Lock()
		h.deleting, h.deleted = false, deleted
		o.mu.Unlock()
	}()
	if err := o.jobs.Judge(ctx, h.name, judged); err != nil {
		o.logger.Warn("Noting the judgement on the Job failed; it is noted and the Job deleted at a later read that shows the Job still due", "job_name", h.name, "error", err)
		return
	}
	if err := o.jobs.Delete(ctx, h.name); err != nil {
		o.logger.Warn("Deleting the Job failed; deleted again at a later read that shows the Job still due", "job_name", h.name, "error", err)
		return
	}
	o.record.Info("Job deleted", "event", eventJobDeleted, "job_name", h.name, "attempt", h.attempt, "why", judged.Ending)
	deleted = true
}

// deleteDue reports whether obs shows the Job of the attempt h, which the
// worker judged, standing while the worker's own Delete has not gone
// through (the note or the Delete failed, or a restarted worker found the
// judgement on the Job and has not deleted it yet) and is not under way, and
// the attempt not decided: a container that exited already leaves its Job to
// end on its own, its record kept with the judgement.
func (o *Owner) deleteDue(h *held, obs attempt.Observation) bool {
	o.mu.Lock()
	judged, deleted, deleting := h.judged, h.deleted, h.deleting
	o.mu.Unlock()
	return judged != nil && !deleted && !deleting && obs.JobPresent && !obs.JobDeleting && !obs.Decided()
}

// ensureDeleted notes the judgement on the Job of the attempt h and deletes
// the Job when live shows it due (deleteDue). Its callers pass a live read
// only: a copy that lags could still show standing the Job of a pod that
// already finished, whose record is then sealed instead.
func (o *Owner) ensureDeleted(ctx context.Context, h *held, live attempt.Observation) {
	if !o.deleteDue(h, live) {
		return
	}
	o.mu.Lock()
	judged := *h.judged
	o.mu.Unlock()
	o.endJudged(ctx, h, judged)
}

// mainName names the recipe's main container of the attempt's pod.
func mainName(obs attempt.Observation) string {
	for _, p := range obs.Pods {
		if p.Main.Name != "" {
			return p.Main.Name
		}
	}
	return ""
}

// finish hands over the outputs of an attempt that ended and, when it failed
// (attempt.Record.Failed), its failed-log copy, which the pass over its log
// wrote in the worker's file folder, seals its exit record on its Job (when
// the Job still exists) and sends it. The log is the one that stands for the
// attempt's (attempt.Observation.LogContainer): the recipe's main
// container's, or, when it never started, the log of the init container that
// failed. The pass over it (ports.LogCopies.Passed, waited for within
// StoreWait) gives the record its last lines and byte total and, for the main
// container, its result block; a failed stage-in step, whose log no pass
// follows, gets its pass over a read of its log (PassOver). Each init
// container that ran gives the result block its pass found, which travels on
// its end in the record. The stage-in step's log, read line by line, says
// what became of each input, and the stage-out step's why it did not stage
// out an output. The outputs, the failed-log copy and the wait for the
// customer's bucket to land the full log, which the record names with whether
// the bucket holds it whole, go side by side; one that cannot end within
// StoreWait is left out, and the record says so.
func (o *Owner) finish(ctx context.Context, h *held, obs attempt.Observation) {
	storeCtx, cancel := context.WithTimeout(ctx, o.cfg.StoreWait)
	defer cancel()
	stored := make(chan []attempt.FileEnd, 1)
	go func() { stored <- o.storeOutputs(storeCtx, h, obs) }()

	logContainer := obs.LogContainer()
	var full ports.FullLog
	if logContainer != "" {
		full = o.copies.Passed(storeCtx, h.attempt, logContainer)
	}
	o.mu.Lock()
	ends := obs.ContainerEnds(h.mainEnd)
	o.mu.Unlock()
	var files []attempt.FileEnd
	for i, c := range ends {
		switch {
		case !c.Init || (c.StartedAt == nil && !c.Terminated):
		case c.Name == recipe.StageInContainer:
			files = o.printedFiles(ctx, h, c.Name)
			if c.Name == logContainer {
				full = o.passOverStageStep(storeCtx, h, c.Name)
			}
		default:
			printed := full.Printed
			if c.Name != logContainer {
				printed = o.copies.Passed(storeCtx, h.attempt, c.Name).Printed
			}
			ends[i].ResultBlock, ends[i].ResultBlockBytes = printed.ResultBlock, printed.ResultBlockBytes
		}
	}
	o.mu.Lock()
	judged := h.judged
	o.mu.Unlock()
	ending, text := obs.Ending(judged, h.sizeKey)
	var refusal pkgmodel.WorkerRefusal
	detail, stampRefused := refusedRequiredInput(h.inputs, files)
	if stampRefused {
		ending, refusal, text = pkgmodel.WorkerEndingRefused, pkgmodel.WorkerRefusalStampMismatch,
			rules.Refusal{Rule: pkgmodel.WorkerRefusalStampMismatch, Text: detail}.Sentence()
	}
	delivered := make(chan string, 1)
	go func() {
		location := ""
		if (attempt.Record{Ending: ending, Containers: ends}).Failed() && full.Printed.Bytes > 0 {
			location = o.deliver(storeCtx, h, logContainer)
		}
		delivered <- location
	}()
	if full.Location != "" {
		full.Complete = o.copies.Copied(storeCtx, h.attempt, logContainer).Complete
	}
	location := <-delivered
	files = append(files, <-stored...)
	if full.Location != "" && !full.Complete {
		o.logger.Warn("The customer's bucket does not hold the attempt's whole log; its exit record says so", "job_name", h.name,
			"location", full.Location)
	}
	rec := attempt.Record{Attempt: h.attempt, Intent: h.intent, Ending: ending, Refusal: refusal, PlatformText: text,
		Containers: ends, LogLocation: location, LastLines: full.Printed.LastLines, JobSucceeded: obs.JobSucceeded, Files: files,
		CustomerLog: full.Location, CustomerLogComplete: full.Complete}
	if logContainer == mainName(obs) {
		// The record's result block is the main container's own; a failed
		// init container's block travels on its end.
		rec.ResultBlock, rec.ResultBlockBytes = full.Printed.ResultBlock, full.Printed.ResultBlockBytes
	}
	if logContainer != "" {
		rec.Output = []attempt.OutputTotal{{Container: logContainer, Bytes: full.Printed.Bytes, Complete: full.ReadToEnd}}
	}
	o.mu.Lock()
	rec = rec.Measured(h.facts.telemetry, &h.taken, o.clock.Read())
	h.sealing = true
	o.mu.Unlock()
	rec = rec.Bounded().Sealed()
	job := ""
	if obs.JobPresent {
		if err := o.jobs.Seal(ctx, h.name, rec); err != nil {
			o.logger.Warn("Sealing the exit record on the Job failed; the attempt is finished again at the next check",
				"job_name", h.name, "error", err)
			o.mu.Lock()
			h.finishing, h.sealing = false, false
			o.mu.Unlock()
			return
		}
		job = h.name
	}
	if stampRefused {
		// Written once the record is sealed, so an attempt finished again
		// after a failed seal has one line.
		o.record.Warn("Refusing an attempt whose required input does not match its stamp", "event", eventRecipeRefused,
			"rule", refusal, "number", h.intent, "attempt", h.attempt, "job_name", h.name, "reason", detail)
	}
	if len(h.outputs) > 0 && o.outputs != nil {
		if err := o.outputs.Release(h.attempt); err != nil {
			o.logger.Warn("Releasing the attempt's held outputs failed; they go once its Job is gone and the worker starts again",
				"job_name", h.name, "error", err)
		}
	}
	o.mu.Lock()
	delete(o.held, h.name)
	o.unstored[h.attempt] = &unstored{record: rec, job: job, task: h.task}
	o.numbers.Release(h.attempt)
	o.mu.Unlock()
	o.live.Release(h.attempt)
	o.copies.Release(h.attempt)
	o.logger.Info("Attempt ended", "job_name", h.name, "attempt", h.attempt, "ending", ending, "digest", rec.Digest)
	o.resendAttempt(h.attempt)
}

// passOverStageStep runs the pass over the log of the stage step of h's Job
// named container, which stands for the attempt: no pass follows a stage
// step's log as it prints.
func (o *Owner) passOverStageStep(ctx context.Context, h *held, container string) ports.FullLog {
	log, err := o.jobs.ReadLog(ctx, h.name, container)
	if err != nil {
		o.logger.Warn("Reading the log of a stage step failed", "job_name", h.name, "container", container, "error", err)
		return ports.FullLog{}
	}
	defer func() { _ = log.Close() }()
	return o.copies.PassOver(ctx, h.attempt, h.name, container, log)
}

// printedFiles reads, line by line, the log of the stage step of h's Job
// named container, and returns what it says became of each file; nil when
// the log cannot be read.
func (o *Owner) printedFiles(ctx context.Context, h *held, container string) []attempt.FileEnd {
	log, err := o.jobs.ReadLog(ctx, h.name, container)
	if err != nil {
		o.logger.Warn("Reading the log of a stage step failed", "job_name", h.name, "container", container, "error", err)
		return nil
	}
	defer func() { _ = log.Close() }()
	files, err := attempt.PrintedFiles(log)
	if err != nil {
		o.logger.Warn("Reading the log of a stage step broke off; what it said after the break is left out", "job_name", h.name,
			"container", container, "error", err)
	}
	return files
}

// refusedRequiredInput returns why the worker refused a required input of
// inputs, as the stage-in step's line of it says, and true, when the step
// printed one refused: the worker serves no input that does not match its
// stamp, so no container that reads it ever ran.
func refusedRequiredInput(inputs []recipe.File, printed []attempt.FileEnd) (string, bool) {
	required := map[string]bool{}
	for _, in := range inputs {
		required[in.ID] = !in.Optional
	}
	for _, f := range printed {
		if !f.Output && f.State == pkgmodel.WorkerFileStateRefused && required[f.File] {
			return f.Detail, true
		}
	}
	return "", false
}

// storeOutputs hands execution-controller the outputs of h's attempt, which
// its stage-out step staged out, until ctx ends, and returns what became of
// each one; it reads the stage-out step's log for why it did not stage one
// out.
func (o *Owner) storeOutputs(ctx context.Context, h *held, obs attempt.Observation) []attempt.FileEnd {
	if len(h.outputs) == 0 {
		return nil
	}
	if o.outputs == nil {
		ends := make([]attempt.FileEnd, 0, len(h.outputs))
		for _, f := range h.outputs {
			ends = append(ends, attempt.FileEnd{File: f.ID, Output: true, State: pkgmodel.WorkerFileStateMissing,
				Detail: "this worker hands over no outputs"})
		}
		return ends
	}
	var printed []attempt.FileEnd
	if obs.StageOutRan() {
		printed = o.printedFiles(ctx, h, recipe.StageOutContainer)
	} else {
		for _, f := range h.outputs {
			printed = append(printed, attempt.FileEnd{File: f.ID, Output: true, State: pkgmodel.WorkerFileStateMissing,
				Detail: "the stage-out step did not run: the recipe's containers did not all succeed"})
		}
	}
	ends := o.outputs.Store(ctx, h.attempt, h.outputs, printed)
	for _, e := range ends {
		if e.State != pkgmodel.WorkerFileStateStored {
			o.logger.Warn("An output of the attempt is missing", "job_name", h.name, "file", e.File, "detail", e.Detail)
		}
	}
	return ends
}

// deliver hands execution-controller the failed-log copy of the log of h's
// attempt's container, read from the worker's file folder, trying again, from
// the disk again, until it is stored, refused, or ctx ends (StoreWait), and
// returns where it was stored (empty when it was not).
func (o *Owner) deliver(ctx context.Context, h *held, container string) string {
	wait := time.Second
	for {
		location, refused, err := o.deliverOnce(ctx, h, container)
		switch {
		case errors.Is(err, ports.ErrLogNotFound):
			o.logger.Warn("The worker's file folder holds no failed-log copy of the attempt's log; its exit record goes without it",
				"job_name", h.name, "container", container, "error", err)
			return ""
		case err == nil && refused == "":
			return location
		case refused != "":
			o.logger.Warn("execution-controller refused the attempt's log", "job_name", h.name, "reason", refused)
			return ""
		}
		o.logger.Warn("Delivering the attempt's log failed; trying again", "job_name", h.name, "error", err)
		select {
		case <-time.After(wait):
			wait = min(wait*2, 15*time.Second)
		case <-ctx.Done():
			o.logger.Error("The attempt's log could not be stored in time; its exit record goes without it",
				"job_name", h.name, "waited", o.cfg.StoreWait)
			return ""
		}
	}
}

// deliverOnce opens the failed-log copy of the log of h's attempt's container
// and hands it to execution-controller.
func (o *Owner) deliverOnce(ctx context.Context, h *held, container string) (location, refused string, err error) {
	log, err := o.copies.OpenFailedCopy(h.attempt, container)
	if err != nil {
		return "", "", err
	}
	defer func() { _ = log.Close() }()
	return o.logs.DeliverLog(ctx, h.attempt, log)
}

// cleanup forgets the runs stopped longer than fenceKeep ago and deletes the
// Jobs whose exit record was stored longer than JobTTL ago, one after
// another, starting at most CleanupRate deletes a second: no delete starts
// before next, and it returns the time the delete after its last may start.
// The wait between two deletes is real time, whatever clock tells the Jobs'
// age.
func (o *Owner) cleanup(ctx context.Context, next time.Time) time.Time {
	o.mu.Lock()
	for runID, at := range o.fenced {
		if o.now().Sub(at) >= fenceKeep {
			delete(o.fenced, runID)
		}
	}
	o.mu.Unlock()
	jobs, err := o.jobs.List(ctx)
	if err != nil {
		o.logger.Warn("Listing the worker's Jobs failed; tried again at the next cleanup", "error", err)
		return next
	}
	gap := time.Duration(float64(time.Second) / o.cfg.CleanupRate)
	for _, j := range jobs {
		if j.StoredAt == nil || o.now().Sub(*j.StoredAt) < o.cfg.JobTTL {
			continue
		}
		if wait := time.Until(next); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return next
			}
		}
		next = time.Now().Add(gap)
		if err := o.jobs.Delete(ctx, j.Name); err != nil {
			o.logger.Warn("Deleting a finished Job failed; tried again at the next cleanup", "job_name", j.Name, "error", err)
			continue
		}
		o.record.Info("Deleted a finished Job once its debugging window passed", "event", eventJobDeleted, "job_name", j.Name,
			"attempt", j.Attempt, "why", whyDebuggingWindowPassed)
	}
	return next
}
