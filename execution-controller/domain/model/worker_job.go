package model

import (
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/carolsimone/continuo/execution-controller/domain/command"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/google/uuid"
)

// NewWorkerJob starts one try of a schema Job (ModeSchemaCreate,
// ModeSchemaDrop) or of a dependents drop (ModeDependentsDrop), pending and due now.
// Each try is a deployment of its own, with an id of its own, so the worker
// keeps each try apart. It refuses every other mode.
func NewWorkerJob(mode Mode, job command.WorkerJob, now time.Time) (*Deployment, error) {
	if !mode.IsWorkerJob() {
		return nil, fmt.Errorf("a %s deployment is no schema Job or dependents drop", mode)
	}
	id := uuid.New()
	if job.JobName == "" {
		job.JobName = workerJobName(mode, job, id)
	}
	return &Deployment{
		id:            id,
		mode:          mode,
		job:           job,
		status:        StatusPending,
		maxRetries:    defaultMaxRetries,
		nextAttemptAt: now,
		createdAt:     now,
	}, nil
}

// ReconstituteWorkerJob rebuilds a schema Job's or a dependents drop's try from
// its persisted state; a repository calls it, then HydrateWorker when the
// try was handed to the worker.
func ReconstituteWorkerJob(
	id uuid.UUID, mode Mode, job command.WorkerJob, status Status,
	nextAttemptAt, createdAt time.Time, deployedAt *time.Time, errorMessage *string,
	outcome string, outcomeAt *time.Time, facts AttemptFacts,
) *Deployment {
	return &Deployment{
		id:            id,
		mode:          mode,
		job:           job,
		status:        status,
		maxRetries:    defaultMaxRetries,
		nextAttemptAt: nextAttemptAt,
		createdAt:     createdAt,
		deployedAt:    deployedAt,
		errorMessage:  errorMessage,
		outcome:       outcome,
		outcomeAt:     outcomeAt,
		facts:         facts,
	}
}

// WorkerJob is the try's command; its zero value for any deployment that is
// no schema Job or dependents drop.
func (d *Deployment) WorkerJob() command.WorkerJob { return d.job }

// maxWorkerJobNameLen caps the name of a schema Job's or a dependents drop's Job.
// Kubernetes copies a Job's name into its pod's job-name label (63
// characters) and derives the pod's name from it, so the cap leaves room for
// the pod name's suffix.
const maxWorkerJobNameLen = 52

// dnsUnsafe matches runs of characters a Kubernetes object name may not hold.
var dnsUnsafe = regexp.MustCompile(`[^a-z0-9-]+`)

// workerJobName names the Job of one try: what it does, the schema or
// relation it acts on, cut to fit, and the first 8 characters of the try's id, so
// every try, even of one schema, has a Job of its own and the worker never
// adopts an earlier try's Job for a later one.
func workerJobName(mode Mode, job command.WorkerJob, id uuid.UUID) string {
	prefix, subject := "ensure-schema-", job.CandidateSchema
	switch mode {
	case ModeSchemaDrop:
		prefix = "drop-schema-"
	case ModeDependentsDrop:
		prefix, subject = "drop-dependents-", job.Relation()
	}
	suffix := "-" + strings.ReplaceAll(id.String(), "-", "")[:8]
	head := strings.Trim(dnsUnsafe.ReplaceAllString(strings.ToLower(subject), "-"), "-")
	if room := maxWorkerJobNameLen - len(prefix) - len(suffix); len(head) > room {
		head = strings.TrimRight(head[:room], "-")
	}
	return prefix + head + suffix
}

// How long the worker may take to create the Job of a try it was handed (the
// try's start-by time, counted from the hand-over): a schema Job's a minute,
// enough for a worker that reconnects, so a worker that does not answer
// fails the try soon after (UnansweredRun); a dependents drop's 15 seconds,
// so a worker whose clock runs fast by as much as
// workerprotocol.ClockOffsetLimit still finds the Run before its start-by
// time. The drop's Job ends within 30 seconds of its creation, so it answers
// within DependentsDropWait, the time its seed load's report waits for its
// answer, with 10 seconds left to read its log and send its exit record (a
// worker whose clock runs slow may create it later; its answer then changes
// nothing).
const (
	SchemaJobStartWithin      = time.Minute
	DependentsDropStartWithin = 15 * time.Second
	DependentsDropWait        = 55 * time.Second
)

// StartWithin is how long the worker may take to create the Job of a try of
// mode, a schema Job or a dependents drop.
func StartWithin(mode Mode) time.Duration {
	if mode == ModeDependentsDrop {
		return DependentsDropStartWithin
	}
	return SchemaJobStartWithin
}

// FailWhileOffline fails a release check leg's node, or a schema Job's or a
// dependents drop's try, handed to a worker that stayed offline past the
// moment no pod of it can run (NoPodRunsAfter, Mode.SettledWhileOffline): its
// Job, if the worker created one, ended in the worker's cluster, and only a
// worker that comes back could say how. It returns the note it fails with.
func (d *Deployment) FailWhileOffline(since time.Time) (string, error) {
	if !d.mode.SettledWhileOffline() || !d.RunsOnWorker() || !d.AwaitingResult() || d.worker.exitDigest != "" {
		return "", fmt.Errorf("deployment %s in status %q is no try of a worker awaiting its exit record", d.id, d.status)
	}
	note := "worker offline since " + since.UTC().Format(time.RFC3339)
	d.Observe(AttemptFacts{Reason: pkgmodel.FailureReasonWorkerOffline, Message: note})
	return note, nil
}

// The tries of a schema Job: a create is tried three times, 5 then 10
// seconds apart, since a release check waits for it; a drop six times, a
// minute then each wait twice the last (31 minutes in all), since a passing
// warehouse failure may need longer to clear. A try whose recipe the worker
// refused, whose Job got no machine or whose Job was killed at its memory limit
// is the last (workerjobs.Service). A
// dependents drop is tried once: its seed load waits for it no longer than 55
// seconds.
const (
	createTries = 3
	dropTries   = 6
)

var (
	createFirstWait = 5 * time.Second
	dropFirstWait   = time.Minute
)

// NextTry returns the schema Job's next try after this one failed: pending,
// due once its wait has passed, and false when the tries are spent or the
// deployment is no schema Job.
func (d *Deployment) NextTry(now time.Time) (*Deployment, bool) {
	tries, wait := 0, time.Duration(0)
	switch d.mode {
	case ModeSchemaCreate:
		tries, wait = createTries, createFirstWait
	case ModeSchemaDrop:
		tries, wait = dropTries, dropFirstWait
	}
	if d.job.Try >= tries {
		return nil, false
	}
	job := d.job
	job.Try++
	job.JobName = ""
	next, err := NewWorkerJob(d.mode, job, now)
	if err != nil {
		return nil, false
	}
	next.nextAttemptAt = now.Add(wait << (d.job.Try - 1))
	return next, true
}

// EndTry records how a try the worker ran ended, by the verdict v: done,
// with the outcome "ok", "stopped" or "failed" and, when it failed, message.
func (d *Deployment) EndTry(v Verdict, message string, now time.Time) error {
	if !d.mode.IsWorkerJob() {
		return fmt.Errorf("EndTry called on %s deployment %s", d.mode, d.id)
	}
	outcome := "ok"
	switch {
	case v.Stopped:
		outcome = OutcomeStopped
	case !v.Succeeded:
		outcome = "failed"
		d.setError(message)
	}
	return d.settle(outcome, now)
}

// FailBeforeHandOver ends, failed with message, a reserved try that could not
// be handed to the worker: the tenant has no worker, or its recipe could not
// be written.
func (d *Deployment) FailBeforeHandOver(message string, now time.Time) error {
	if !d.mode.IsWorkerJob() {
		return fmt.Errorf("FailBeforeHandOver called on %s deployment %s", d.mode, d.id)
	}
	return d.failBeforeStart(message, now)
}

// HoldForSchema holds a new validation or seed-build row behind its leg's
// gate until the candidate schema exists. It is called before the row is
// first stored.
func (d *Deployment) HoldForSchema() error {
	if d.mode != ModeValidation && d.mode != ModeSeedBuild {
		return fmt.Errorf("deployment %s of mode %s waits for no candidate schema", d.id, d.mode)
	}
	if d.status != StatusPending && d.status != StatusBlocked {
		return fmt.Errorf("deployment %s is %q, not new", d.id, d.status)
	}
	d.status = StatusGated
	return nil
}

// OpenGate queues a row held for its candidate schema as it would have queued
// without the gate: blocked behind its in-leg upstreams when it has any, due
// at now otherwise.
func (d *Deployment) OpenGate(now time.Time) error {
	if d.status != StatusGated {
		return fmt.Errorf("deployment %s is %q, not held for its candidate schema", d.id, d.status)
	}
	if d.mode == ModeValidation && len(d.validationCmd.UpstreamNodeIDs) > 0 {
		return d.moveTo(StatusBlocked)
	}
	if err := d.moveTo(StatusPending); err != nil {
		return err
	}
	d.nextAttemptAt = now
	return nil
}

// SkipForSchema ends, skipped with message, a row held for a candidate
// schema that could not be created: it never ran.
func (d *Deployment) SkipForSchema(message string, now time.Time) error {
	if d.status != StatusGated {
		return fmt.Errorf("deployment %s is %q, not held for its candidate schema", d.id, d.status)
	}
	if err := d.moveTo(StatusSkipped); err != nil {
		return err
	}
	d.setError(message)
	d.outcome = "skipped"
	ts := now
	d.outcomeAt = &ts
	return nil
}
