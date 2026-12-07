// Package attempts owns every attempt the worker runs, from its Run intent to
// the deletion of its Job: it acts on intents in number order (a Run creates
// the Job a recipe describes, or adopts one of the same name and labels; a
// Stop ends an attempt and waits until no pod of it can run; a Claim tells
// what the worker holds of an attempt and starts nothing), follows each Job
// with live reads, ends an attempt that cannot start or ran past its
// deadline, and once an attempt ended delivers its log, seals its exit record
// on the Job and sends it until execution-controller answers that it stored
// it. A stored record's Job is deleted after the debugging window. It lists
// every attempt it holds in a snapshot (Snapshot) and keeps the worker's
// "done up to" (attempt.Ledger). What it must remember lives on the Jobs, so
// a restarted worker finds it again (Restore).
package attempts

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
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
	// CreateTries is how many times a Job is tried before the attempt fails
	// to launch, CreateBackoff the first wait between tries, doubled after
	// each. Defaults 3 and 1 second.
	CreateTries   int
	CreateBackoff time.Duration
	// StoreWait is how long an exit record waits for its log to be stored
	// before it goes without it. Default 2 minutes.
	StoreWait time.Duration
	// DeadlineGrace is how long past a Job's deadline the worker waits for
	// Kubernetes to stop it before it deletes the Job itself. Default 30
	// seconds.
	DeadlineGrace time.Duration
	// StopWait is how long acting on a Stop waits for the pods of the stopped
	// attempt to finish before it goes on to the next intent, and StopPoll
	// how often it reads them in the meantime. Defaults 60 seconds and 500
	// milliseconds.
	StopWait time.Duration
	StopPoll time.Duration
}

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
	def(&c.DeadlineGrace, 30*time.Second)
	def(&c.StopWait, time.Minute)
	def(&c.StopPoll, 500*time.Millisecond)
	if c.CreateTries <= 0 {
		c.CreateTries = 3
	}
	return c
}

// outQueue is how many messages wait for the connector; a message that finds
// it full is dropped: progress is repeated by nothing and harms nothing when
// lost, and an exit record is sent again until it is stored.
const outQueue = 256

// intentQueue is how many intents wait to be acted on.
const intentQueue = 256

// Owner owns the worker's attempts; see the package documentation.
type Owner struct {
	cfg    Config
	jobs   ports.Jobs
	files  ports.Files
	logger *slog.Logger
	now    func() time.Time

	intents chan protocol.Intent
	out     chan protocol.Outgoing

	mu     sync.Mutex
	ledger attempt.Ledger
	// held are the attempts whose Job runs, by Job name.
	held map[string]*held
	// unstored are the exit records that wait for execution-controller to
	// store them, by attempt.
	unstored map[string]*unstored
	// claims are the Claims, by attempt, whose answer waits for Kubernetes to
	// list the worker's Jobs; each holds "done up to" below its intent number.
	claims map[string]uint64
}

// held is one attempt whose Job the worker follows. Its last three fields
// change while the worker follows the attempt: Owner.mu guards them.
type held struct {
	name, attempt    string
	intent           uint64
	createdAt        time.Time
	startTimeout     time.Duration
	deadline         time.Duration
	stopOnStartError bool
	// judged is how the worker judged the attempt when it ended it itself,
	// nil until it did.
	judged *attempt.Judged
	// running is the main container's start, nil until it was reported.
	running *protocol.ContainerRunning
	// finishing is true while the attempt's log is delivered and its record
	// sealed.
	finishing bool
}

// heldOf returns the attempt the worker follows for the Job j describes.
func heldOf(j ports.HeldJob) *held {
	return &held{name: j.Name, attempt: j.Attempt, intent: j.Intent, createdAt: j.CreatedAt,
		startTimeout: j.StartTimeout, deadline: j.Deadline, stopOnStartError: j.StopOnStartError, judged: j.Judged}
}

// unstored is an exit record waiting to be stored; job is the Job it is
// sealed on, empty for a Run that got no Job.
type unstored struct {
	record attempt.Record
	job    string
}

// New returns an Owner; call Restore, then Run.
func New(cfg Config, jobs ports.Jobs, logger *slog.Logger) *Owner {
	return &Owner{cfg: cfg.withDefaults(), jobs: jobs, logger: logger, now: time.Now,
		intents: make(chan protocol.Intent, intentQueue), out: make(chan protocol.Outgoing, outQueue),
		held: map[string]*held{}, unstored: map[string]*unstored{}, claims: map[string]uint64{}}
}

var _ ports.Attempts = (*Owner)(nil)

// Restore reads the Jobs the worker created: a Job whose exit record is
// sealed and not stored has it sent again, and one with no record is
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
			o.unstored[j.Attempt] = &unstored{record: *j.Sealed, job: j.Name}
		case j.Sealed == nil:
			o.held[j.Name] = heldOf(j)
		}
	}
	o.logger.Info("Found the worker's Jobs", "followed", len(o.held), "records_to_send", len(o.unstored))
	return nil
}

// Run acts on intents, follows the held attempts, delivers their logs
// through files, sends again the records that wait to be stored and deletes
// the Jobs whose window passed, until ctx ends.
func (o *Owner) Run(ctx context.Context, files ports.Files) {
	o.files = files
	go o.actOnIntents(ctx)
	check := time.NewTicker(o.cfg.Check)
	defer check.Stop()
	resend := time.NewTicker(o.cfg.Resend)
	defer resend.Stop()
	cleanup := time.NewTicker(o.cfg.Cleanup)
	defer cleanup.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case name := <-o.jobs.Changes():
			o.check(ctx, name)
		case <-check.C:
			for _, name := range o.heldNames() {
				o.check(ctx, name)
			}
			o.answerPendingClaims(ctx)
		case <-resend.C:
			o.resend()
		case <-cleanup.C:
			o.cleanup(ctx)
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

// Snapshot lists every attempt the worker holds, for the connector to send
// first after Welcome: for each, in the order of their attempt ids, a Progress
// marked as snapshot, with the main container's start when it was reported,
// and the exit record sealed for it when execution-controller has not stored
// it; an attempt whose Run got no Job has only its record. SnapshotDone ends
// the list. It is built in one critical section, so an attempt the worker
// acts on or ends meanwhile is either wholly in it or wholly after it (each
// is registered before its message is queued), and it never goes through the
// queue that drops a message when full.
func (o *Owner) Snapshot() []protocol.Outgoing {
	o.mu.Lock()
	defer o.mu.Unlock()
	byAttempt := map[string][]protocol.Outgoing{}
	for _, h := range o.held {
		byAttempt[h.attempt] = []protocol.Outgoing{{Progress: &protocol.Progress{Attempt: h.attempt, AcceptedIntent: h.intent,
			Running: runningOf(h), Snapshot: true}}}
	}
	for att, u := range o.unstored {
		rec := o.toSendLocked(u)
		var msgs []protocol.Outgoing
		if u.job != "" {
			msgs = append(msgs, protocol.Outgoing{Progress: &protocol.Progress{Attempt: att, AcceptedIntent: rec.Intent, Snapshot: true}})
		}
		byAttempt[att] = append(msgs, protocol.Outgoing{Exit: &rec})
	}
	attempts := make([]string, 0, len(byAttempt))
	for att := range byAttempt {
		attempts = append(attempts, att)
	}
	slices.Sort(attempts)
	var out []protocol.Outgoing
	for _, att := range attempts {
		out = append(out, byAttempt[att]...)
	}
	return append(out, protocol.Outgoing{SnapshotDone: &protocol.SnapshotDone{}})
}

// runningOf is a copy of the main container's start of h, nil until it was
// reported; the caller holds o.mu.
func runningOf(h *held) *protocol.ContainerRunning {
	if h.running == nil {
		return nil
	}
	r := *h.running
	return &r
}

// Take queues an intent to act on in number order; it waits while the queue
// is full.
func (o *Owner) Take(ctx context.Context, in protocol.Intent) error {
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
// record: the record is no longer sent, a Run that got no Job no longer holds
// "done up to" back, and a Job is noted stored, to be deleted once the
// debugging window passed.
func (o *Owner) Stored(es protocol.ExitStored) {
	o.mu.Lock()
	u, ok := o.unstored[es.Attempt]
	if ok {
		delete(o.unstored, es.Attempt)
		if u.job == "" {
			o.ledger.Confirmed(u.record.Intent)
		}
	}
	o.mu.Unlock()
	if !ok || u.job == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := o.jobs.MarkStored(ctx, u.job, o.now()); err != nil {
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
	for {
		select {
		case <-ctx.Done():
			return
		case in := <-o.intents:
			o.act(ctx, in)
		}
	}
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
	case in.Claim != nil:
		o.claim(ctx, in.Number, in.Claim.Attempt)
	default:
		o.mu.Lock()
		o.ledger.Acted(in.Number)
		o.mu.Unlock()
		o.logger.Warn("Intent asks for no kind of work this worker knows", "number", in.Number)
	}
}

// run acts on the Run intent number. A Run whose attempt already has a sealed
// record has the record sent again, and one whose Job the worker follows is
// reported accepted again.
func (o *Owner) run(ctx context.Context, number uint64, run *protocol.Run) {
	log := o.logger.With("number", number, "attempt", run.Attempt, "job_name", run.Recipe.Job.Name)
	if err := run.Recipe.Check(); err != nil {
		log.Warn("Refusing a recipe the worker cannot follow", "error", err)
		o.noJob(attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingRefused,
			Refusal: pkgmodel.WorkerRefusalRecipeUnsupported, PlatformText: err.Error()})
		return
	}
	o.mu.Lock()
	_, sealed := o.unstored[run.Attempt]
	o.mu.Unlock()
	if sealed {
		o.mu.Lock()
		o.ledger.Acted(number)
		o.mu.Unlock()
		o.resend()
		return
	}
	createdAt, adopted, err := o.create(ctx, run, number)
	switch {
	case errors.Is(err, ports.ErrNameTaken):
		log.Warn("A Job of the name exists for another attempt; no Job is created", "error", err)
		o.noJob(attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingNameTaken, PlatformText: err.Error()})
		return
	case err != nil:
		log.Error("Kubernetes refused the Job on every try", "tries", o.cfg.CreateTries, "error", err)
		o.noJob(attempt.Record{Attempt: run.Attempt, Intent: number, Ending: pkgmodel.WorkerEndingLaunchFailed, PlatformText: err.Error()})
		return
	}
	j := run.Recipe.Job
	o.mu.Lock()
	o.ledger.Acted(number)
	if _, ok := o.held[j.Name]; !ok {
		o.held[j.Name] = &held{name: j.Name, attempt: run.Attempt, intent: number, createdAt: createdAt,
			startTimeout: time.Duration(j.StartTimeoutSeconds) * time.Second, deadline: time.Duration(j.DeadlineSeconds) * time.Second,
			stopOnStartError: j.StopOnStartError}
	}
	done := o.ledger.DoneUpTo()
	o.mu.Unlock()
	log.Info("Run accepted", "adopted", adopted)
	o.emit(protocol.Outgoing{Progress: &protocol.Progress{Attempt: run.Attempt, AcceptedIntent: number, DoneUpTo: done}})
}

// create creates the Run's Job, trying again with a growing wait while
// Kubernetes refuses it, CreateTries times in all, and returns when the Job
// was created: an adopted Job's start timeout counts from its own creation.
func (o *Owner) create(ctx context.Context, run *protocol.Run, number uint64) (time.Time, bool, error) {
	wait := o.cfg.CreateBackoff
	var err error
	for try := 1; try <= o.cfg.CreateTries; try++ {
		createdAt, adopted, createErr := o.jobs.Create(ctx, run.Attempt, number, run.Recipe)
		err = createErr
		if err == nil || errors.Is(err, ports.ErrNameTaken) {
			return createdAt, adopted, err
		}
		if try < o.cfg.CreateTries {
			o.logger.Warn("Creating the Job failed; trying again", "job_name", run.Recipe.Job.Name, "try", try, "error", err)
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return time.Time{}, false, ctx.Err()
			}
			wait *= 2
		}
	}
	return time.Time{}, false, err
}

// noJob answers, with rec, a Run the worker acted on without creating a
// Job, or a Claim of an attempt it knows nothing of: the record, carrying
// "done up to", waits to be stored and is sent until it is.
func (o *Owner) noJob(rec attempt.Record) {
	o.mu.Lock()
	o.ledger.Refused(rec.Intent)
	rec.DoneUpTo = o.ledger.DoneUpToWith(rec.Intent)
	rec = rec.Bounded().Sealed()
	o.unstored[rec.Attempt] = &unstored{record: rec}
	o.mu.Unlock()
	o.emit(protocol.Outgoing{Exit: &rec})
}

// stopText is the platform text of an attempt the worker ended because
// execution-controller asked it to.
const stopText = "execution-controller asked the worker to stop the attempt"

// stop acts on the Stop intent number for attempt att. An attempt the worker
// follows is judged stopped and its Job deleted with its pods, and the intent
// is acted on only once no pod of the attempt can run again (or StopWait
// passed), so no later intent starts work beside a pod that still runs; the
// attempt then ends through its normal path, with an exit record that says
// stopped. An attempt whose pods had all finished before the Stop reached the
// worker keeps its own result. An attempt whose record is sealed has it sent
// again, and one the worker holds nothing of needs nothing.
func (o *Owner) stop(ctx context.Context, number uint64, att string) {
	log := o.logger.With("number", number, "attempt", att)
	o.mu.Lock()
	o.ledger.Acted(number)
	h := o.heldAttempt(att)
	_, sealed := o.unstored[att]
	o.mu.Unlock()
	switch {
	case h != nil:
		o.stopHeld(ctx, log, h)
	case sealed:
		log.Info("Stop of an attempt that already ended; its exit record is sent again")
		o.resendAttempt(att)
	default:
		log.Info("Stop of an attempt the worker holds nothing of; nothing to stop")
	}
}

// stopHeld judges the attempt h stopped and waits until its pods are gone.
func (o *Owner) stopHeld(ctx context.Context, log *slog.Logger, h *held) {
	if obs, err := o.jobs.Observe(ctx, h.name); err == nil && obs.Ended() {
		log.Info("The attempt ended before the Stop reached the worker; it keeps its own result", "job_name", h.name)
		return
	}
	judged := o.judge(h, attempt.Judged{Ending: pkgmodel.WorkerEndingStopped, Text: stopText})
	log.Warn("Stopping an attempt; its Job is deleted", "job_name", h.name, "ending", judged.Ending)
	deadline := time.Now().Add(o.cfg.StopWait)
	for {
		obs, err := o.jobs.Observe(ctx, h.name)
		switch {
		case err != nil:
			log.Warn("Reading the Job failed; read again", "job_name", h.name, "error", err)
		case obs.Ended():
			return
		case obs.JobPresent && !obs.JobDeleting:
			o.endJudged(ctx, h, judged)
		}
		if !time.Now().Before(deadline) {
			log.Warn("A pod of a stopped attempt still runs; the next intent is acted on", "job_name", h.name, "waited", o.cfg.StopWait.String())
			return
		}
		select {
		case <-time.After(o.cfg.StopPoll):
		case <-ctx.Done():
			return
		}
	}
}

// claim acts on the Claim intent number for attempt att: it tells what the
// worker holds of it and starts nothing. An attempt it follows is reported
// accepted, with the main container's start when it has one; one whose record
// is sealed has the record sent too, whether or not execution-controller
// stored it (a Job kept for debugging still holds it); one the worker holds
// nothing of is answered with an exit record whose ending is unknown_attempt,
// which waits to be stored like the record of a Run that got no Job.
func (o *Owner) claim(ctx context.Context, number uint64, att string) {
	o.mu.Lock()
	o.ledger.Acted(number)
	h := o.heldAttempt(att)
	u := o.unstored[att]
	o.mu.Unlock()
	switch {
	case h != nil:
		o.reportHeld(h)
		return
	case u != nil:
		if u.job != "" {
			o.emitAccepted(att, u.record.Intent)
		}
		o.resendAttempt(att)
		return
	}
	o.answerFromJobs(ctx, number, att)
}

// answerFromJobs answers the Claim number for attempt att, which the worker
// does not follow and holds no record of, from the Jobs Kubernetes lists: a
// Job of the attempt that holds a sealed record is reported with its record,
// one that holds none is followed from now on, and none at all is answered
// unknown_attempt. While Kubernetes cannot list the Jobs the Claim stays
// pending: "done up to" is held below it, so a worker that restarts meanwhile
// is sent the Claim again, and answerPendingClaims tries again at each check.
func (o *Owner) answerFromJobs(ctx context.Context, number uint64, att string) {
	log := o.logger.With("number", number, "attempt", att)
	job, found, err := o.jobOfAttempt(ctx, att)
	if err != nil {
		log.Error("Listing the worker's Jobs failed; the Claim is answered once they can be listed", "error", err)
		o.mu.Lock()
		o.ledger.Refused(number)
		o.claims[att] = number
		o.mu.Unlock()
		return
	}
	o.mu.Lock()
	delete(o.claims, att)
	o.ledger.Confirmed(number)
	o.mu.Unlock()
	switch {
	case found && job.Sealed != nil:
		o.emitAccepted(att, job.Intent)
		o.emit(protocol.Outgoing{Exit: job.Sealed})
	case found:
		o.mu.Lock()
		h := o.held[job.Name]
		if h == nil {
			h = heldOf(job)
			o.held[job.Name] = h
		}
		o.mu.Unlock()
		o.reportHeld(h)
	default:
		log.Info("The worker holds no Job and no exit record of the attempt")
		o.noJob(attempt.Record{Attempt: att, Intent: number, Ending: pkgmodel.WorkerEndingUnknownAttempt,
			PlatformText: "the worker holds no Job and no exit record of the attempt"})
	}
}

// answerPendingClaims answers again each Claim that waited for Kubernetes to
// list the worker's Jobs.
func (o *Owner) answerPendingClaims(ctx context.Context) {
	o.mu.Lock()
	pending := make(map[string]uint64, len(o.claims))
	for att, number := range o.claims {
		pending[att] = number
	}
	o.mu.Unlock()
	for att, number := range pending {
		o.answerFromJobs(ctx, number, att)
	}
}

// jobOfAttempt finds the Job of attempt att among the Jobs of the worker,
// trying again with a growing wait while Kubernetes fails to list them.
func (o *Owner) jobOfAttempt(ctx context.Context, att string) (ports.HeldJob, bool, error) {
	wait := o.cfg.CreateBackoff
	var err error
	for try := 1; try <= o.cfg.CreateTries; try++ {
		var jobs []ports.HeldJob
		if jobs, err = o.jobs.List(ctx); err == nil {
			for _, j := range jobs {
				if j.Attempt == att {
					return j, true, nil
				}
			}
			return ports.HeldJob{}, false, nil
		}
		if try < o.cfg.CreateTries {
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

// reportHeld tells that the worker follows h's attempt, with the main
// container's start when it was reported.
func (o *Owner) reportHeld(h *held) {
	o.mu.Lock()
	p := protocol.Progress{Attempt: h.attempt, AcceptedIntent: h.intent, Running: runningOf(h), DoneUpTo: o.ledger.DoneUpTo()}
	o.mu.Unlock()
	o.emit(protocol.Outgoing{Progress: &p})
}

// emitAccepted tells that the worker acted on the Run intent of attempt att.
func (o *Owner) emitAccepted(att string, intent uint64) {
	o.mu.Lock()
	p := protocol.Progress{Attempt: att, AcceptedIntent: intent, DoneUpTo: o.ledger.DoneUpTo()}
	o.mu.Unlock()
	o.emit(protocol.Outgoing{Progress: &p})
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

// toSendLocked returns the record u holds as it is sent now: the record of a
// Run that got no Job carries the "done up to" of now. The caller holds o.mu.
func (o *Owner) toSendLocked(u *unstored) attempt.Record {
	if u.job == "" {
		u.record.DoneUpTo = o.ledger.DoneUpToWith(u.record.Intent)
		u.record = u.record.Sealed()
	}
	return u.record
}

// resend sends every record that waits to be stored.
func (o *Owner) resend() {
	o.mu.Lock()
	records := make([]attempt.Record, 0, len(o.unstored))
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
	var rec attempt.Record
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

// check reads a held attempt's Job and pods: it reports the main container's
// start, ends an attempt that cannot start, did not start within its start
// timeout or ran past its deadline by deleting its Job, deletes again the Job
// of an attempt it judged, and finishes one that ended.
func (o *Owner) check(ctx context.Context, name string) {
	o.mu.Lock()
	h, ok := o.held[name]
	if !ok || h.finishing {
		o.mu.Unlock()
		return
	}
	judged := h.judged
	o.mu.Unlock()
	obs, err := o.jobs.Observe(ctx, name)
	if err != nil {
		o.logger.Warn("Reading the Job failed; read again at the next check", "job_name", name, "error", err)
		return
	}
	if since, started := obs.MainRunningSince(); started {
		o.reportRunning(h, mainName(obs), since)
	}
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
		if obs.JobPresent && !obs.JobDeleting {
			o.endJudged(ctx, h, *judged)
		}
		return
	}
	age := o.now().Sub(h.createdAt)
	if ending, text, stuck := obs.StartError(); stuck && h.stopOnStartError {
		o.end(ctx, h, attempt.Judged{Ending: ending, Text: text})
	} else if !obs.Started() && age >= h.startTimeout {
		o.end(ctx, h, attempt.Judged{Ending: pkgmodel.WorkerEndingStartTimeout, Text: obs.StartTimeoutText(h.startTimeout)})
	} else if age >= h.deadline+o.cfg.DeadlineGrace {
		o.end(ctx, h, attempt.Judged{Ending: pkgmodel.WorkerEndingDeadlineExceeded,
			Text: fmt.Sprintf("the Job ran past its deadline of %s and Kubernetes had not stopped it", h.deadline)})
	}
}

// reportRunning reports the start of h's main container once.
func (o *Owner) reportRunning(h *held, container string, since time.Time) {
	r := protocol.ContainerRunning{Container: container, Main: true, Since: since}
	o.mu.Lock()
	first := h.running == nil
	if first {
		h.running = &r
	}
	o.mu.Unlock()
	if first {
		o.emit(protocol.Outgoing{Progress: &protocol.Progress{Attempt: h.attempt, Running: &r}})
	}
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
// while the Job stands.
func (o *Owner) endJudged(ctx context.Context, h *held, judged attempt.Judged) {
	if err := o.jobs.Judge(ctx, h.name, judged); err != nil {
		o.logger.Warn("Noting the judgement on the Job failed; the Job is deleted once it is noted", "job_name", h.name, "error", err)
		return
	}
	if err := o.jobs.Delete(ctx, h.name); err != nil {
		o.logger.Warn("Deleting the Job failed; deleted again at the next check", "job_name", h.name, "error", err)
	}
}

func mainName(obs attempt.Observation) string {
	for _, p := range obs.Pods {
		if p.Main.Name != "" {
			return p.Main.Name
		}
	}
	return ""
}

// finish delivers the log of an attempt that ended, seals its exit record on
// its Job (when the Job still exists) and sends it. A log that cannot be
// stored within StoreWait is left out, and the record says so.
func (o *Owner) finish(ctx context.Context, h *held, obs attempt.Observation) {
	log, complete := "", false
	if obs.Started() {
		var err error
		log, complete, err = o.jobs.ReadLog(ctx, h.name)
		if err != nil {
			o.logger.Warn("Reading the attempt's log failed", "job_name", h.name, "error", err)
		}
	}
	o.mu.Lock()
	judged := h.judged
	o.mu.Unlock()
	ending, text := obs.Ending(judged)
	block, last := attempt.Printed(log)
	rec := attempt.Record{Attempt: h.attempt, Intent: h.intent, Ending: ending, PlatformText: text,
		Containers: obs.ContainerEnds(), LogLocation: o.deliver(ctx, h, log), ResultBlock: block, LastLines: last,
		JobSucceeded: obs.JobSucceeded}
	if main := mainName(obs); main != "" {
		rec.Output = []attempt.OutputTotal{{Container: main, Bytes: uint64(len(log)), Complete: complete}}
	}
	rec = rec.Bounded().Sealed()
	job := ""
	if obs.JobPresent {
		if err := o.jobs.Seal(ctx, h.name, rec); err != nil {
			o.logger.Warn("Sealing the exit record on the Job failed; the attempt is finished again at the next check",
				"job_name", h.name, "error", err)
			o.mu.Lock()
			h.finishing = false
			o.mu.Unlock()
			return
		}
		job = h.name
	}
	o.mu.Lock()
	delete(o.held, h.name)
	o.unstored[h.attempt] = &unstored{record: rec, job: job}
	o.mu.Unlock()
	o.logger.Info("Attempt ended", "job_name", h.name, "attempt", h.attempt, "ending", ending, "digest", rec.Digest)
	o.emit(protocol.Outgoing{Exit: &rec})
}

// deliver hands execution-controller the attempt's log, trying again until
// it is stored, refused, or StoreWait has passed, and returns where it was
// stored (empty when it was not).
func (o *Owner) deliver(ctx context.Context, h *held, log string) string {
	if log == "" {
		return ""
	}
	ctx, cancel := context.WithTimeout(ctx, o.cfg.StoreWait)
	defer cancel()
	wait := time.Second
	for {
		location, refused, err := o.files.DeliverLog(ctx, h.attempt, log)
		switch {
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

// cleanup deletes the Jobs whose exit record was stored longer than JobTTL
// ago.
func (o *Owner) cleanup(ctx context.Context) {
	jobs, err := o.jobs.List(ctx)
	if err != nil {
		o.logger.Warn("Listing the worker's Jobs failed; tried again at the next cleanup", "error", err)
		return
	}
	for _, j := range jobs {
		if j.StoredAt == nil || o.now().Sub(*j.StoredAt) < o.cfg.JobTTL {
			continue
		}
		if err := o.jobs.Delete(ctx, j.Name); err != nil {
			o.logger.Warn("Deleting a finished Job failed; tried again at the next cleanup", "job_name", j.Name, "error", err)
			continue
		}
		o.logger.Info("Deleted a finished Job once its debugging window passed", "job_name", j.Name, "attempt", j.Attempt)
	}
}
