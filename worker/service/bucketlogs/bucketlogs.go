// Package bucketlogs writes the full log of every container of the worker's
// attempts into the customer's bucket as the container prints it, in one pass
// that also finds what the exit record carries of the log and writes its
// failed-log copy, and checks that the bucket takes writes (start-up check 6).
//
// The owner of the attempts hands the service every read of an attempt's Job
// (Seen). Each container of the recipe that started, the worker's own stage
// steps left out, gets one pass: the service follows the container's log from
// its first byte and writes it to an upload of the object
// <job>/<attempt>/<container>.log under the worker's prefix, which the object
// store sends up in parts as it grows and lands whole once the container
// ended. The log is already masked: mask masks it inside the pod. The same
// bytes go through an attempt.Pass, which finds the log's result block, last
// lines and byte total for the exit record and writes the failed-log copy
// into the worker's file folder (the failed folder), so no whole copy of it is
// held in memory. Once the container ended, the service reads the log again,
// past what it read, until a read brings nothing new, since a follow or a read
// can end early. The failed-log copies are deleted once the attempt is released, and the ones a worker that
// stopped left when it starts again.
//
// The same bytes go into the log's log backup in the worker's file folder
// (ports.LogSpool) too, which is deleted once the bucket landed the log. A
// write the bucket refuses, or a log it refuses to land, gives up the upload
// and fails the bucket check, so the worker is not ready and takes no new
// Run; the follow and its pass go on into the log backup alone, and no log is
// read again because of the bucket. The check runs again every CheckEvery; once it passes,
// every complete log backup goes to the bucket and leaves the file folder. A
// complete log backup a worker left when it stopped goes to the bucket when
// the worker starts again, and a half-written one is deleted.
package bucketlogs

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/service/logtail"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config is how the service waits.
type Config struct {
	// EndWait is how long a copy whose followed log ended, broke or was cut
	// waits for a read that shows its container ended before it opens the log
	// again. Default 5 seconds.
	EndWait time.Duration
	// LastReadWait is how long a copy goes on trying to read the log of an
	// ended container whose reads fail with nothing new, before it ends with
	// what it holds, not complete: well within the time the attempt's record
	// waits for the pass. Default 30 seconds.
	LastReadWait time.Duration
	// RetryWait is how often the log backups are tried again while the
	// bucket takes writes. Default 30 seconds.
	RetryWait time.Duration
	// CheckEvery is how often the bucket check runs again while it fails.
	// Default 1 minute.
	CheckEvery time.Duration
	// CheckTimeout bounds one run of the check. Default 30 seconds.
	CheckTimeout time.Duration
}

func (c Config) withDefaults() Config {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.EndWait, 5*time.Second)
	def(&c.LastReadWait, 30*time.Second)
	def(&c.RetryWait, 30*time.Second)
	def(&c.CheckEvery, time.Minute)
	def(&c.CheckTimeout, 30*time.Second)
	return c
}

// Service writes the logs into the customer's bucket; it implements
// ports.LogCopies and ports.Check (the bucket check).
type Service struct {
	cfg    Config
	logs   ports.LogFollower
	bucket ports.LogBucket
	spool  ports.LogSpool
	// failed holds the failed-log copy of each log followed, until its
	// attempt is released.
	failed ports.LogSpool
	logger *slog.Logger

	mu       sync.Mutex
	attempts map[string]*copies
	// released are the attempts released, with when, so a read taken before
	// the release starts no copy; each is kept for releasedKeep.
	released map[string]time.Time
	// waiting are the keys whose complete log backup waits for the bucket, and
	// uploading those an upload sends to the bucket now.
	waiting   map[string]bool
	uploading map[string]bool
	// problem is why the bucket check fails, nil while it passes;
	// failedAt is when it last failed, and checkedAt when it last ran or a
	// write was refused (zero until then).
	problem   error
	failedAt  time.Time
	checkedAt time.Time
	changed   chan struct{}
	wake      chan struct{}
	// again holds a person's ask to run the check again now.
	again chan struct{}
}

var (
	_ ports.LogCopies = (*Service)(nil)
	_ ports.Check     = (*Service)(nil)
)

// errNotChecked is the bucket check's problem until its first run: a worker
// that has not checked its bucket yet is not ready.
var errNotChecked = errors.New("the customer's bucket is not checked yet")

// releasedKeep is how long a released attempt is remembered: far longer than
// a read the owner took before the release takes to arrive.
const releasedKeep = 10 * time.Minute

// copies is one attempt's copies, by container.
type copies struct {
	byContainer map[string]*copyOf
	released    bool
}

// copyOf is the copy of one container's log.
type copyOf struct {
	key, pod, container string
	// ended is closed once a read showed the container ended.
	ended chan struct{}
	// passed is closed once the pass over the log ended: printed then says
	// what it found, readToEnd whether it read the log to its end, and
	// failedCopy whether the failed folder holds its failed-log copy whole.
	passed     chan struct{}
	printed    attempt.Printed
	readToEnd  bool
	failedCopy bool
	// done is closed once the copy is in the bucket, in its complete log
	// backup, or lost, after passed; whole, inBucket and spooled then say how.
	done     chan struct{}
	whole    bool
	inBucket bool
	spooled  bool
}

// New returns a Service that follows logs with logs and writes them into
// bucket, with a log backup of each in spool until bucket holds it, and the
// failed-log copy of each in failed. It takes up the complete log backups
// spool holds, which Run sends to the bucket, and deletes the half-written
// ones and every failed-log copy failed holds, which a worker that stopped
// left: a pass that needs one writes it again. It does so before it returns,
// so before any follow of its own writes a log backup or a failed-log copy.
func New(cfg Config, logs ports.LogFollower, bucket ports.LogBucket, spool, failed ports.LogSpool, logger *slog.Logger) *Service {
	s := &Service{cfg: cfg.withDefaults(), logs: logs, bucket: bucket, spool: spool, failed: failed, logger: logger, problem: errNotChecked,
		attempts: map[string]*copies{}, released: map[string]time.Time{}, waiting: map[string]bool{}, uploading: map[string]bool{},
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1), again: make(chan struct{}, 1)}
	keys, err := spool.Complete()
	if err != nil {
		s.logger.Error("Listing the log backups in the worker's file folder failed; they stay there", "error", err)
	}
	for _, k := range keys {
		s.waiting[k] = true
	}
	left, err := failed.Complete()
	if err != nil {
		s.logger.Warn("Listing the failed-log copies in the worker's file folder failed; they stay there", "error", err)
	}
	for _, key := range left {
		if err := failed.Remove(key); err != nil {
			s.logger.Warn("Deleting a failed-log copy in the worker's file folder failed", "key", key, "error", err)
		}
	}
	return s
}

// Key is the key of the log of an attempt's container in the bucket, under
// the worker's prefix: <job>/<attempt>/<container>.log.
func Key(job, attemptID, container string) string {
	return job + "/" + attemptID + "/" + container + ".log"
}

// Seen starts a copy of each container of the recipe obs shows started that
// has none, and tells each copy whose container obs shows ended that it
// ended. ctx bounds the copies.
func (s *Service) Seen(ctx context.Context, attemptID, job string, obs attempt.Observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, gone := s.released[attemptID]; gone {
		return
	}
	a := s.attempts[attemptID]
	if a == nil {
		a = &copies{byContainer: map[string]*copyOf{}}
		s.attempts[attemptID] = a
	}
	if a.released {
		return
	}
	for _, p := range obs.Pods {
		for _, c := range append(append([]attempt.Container{}, p.Inits...), p.Main) {
			if c.Name == "" || c.Name == recipe.StageInContainer || c.Name == recipe.StageOutContainer {
				continue
			}
			cp := a.byContainer[c.Name]
			first := cp == nil
			if first {
				if c.StartedAt == nil {
					continue
				}
				cp = &copyOf{key: Key(job, attemptID, c.Name), pod: p.Name, container: c.Name, ended: make(chan struct{}),
					passed: make(chan struct{}), done: make(chan struct{})}
				a.byContainer[c.Name] = cp
			}
			if c.Terminated && cp.pod == p.Name && !isClosed(cp.ended) {
				close(cp.ended)
			}
			if first {
				// The copy starts with the end already told, so the log of a
				// container that ended is read and never followed.
				go s.follow(ctx, cp)
			}
		}
	}
}

// Passed implements ports.LogCopies: it waits until the pass over the log
// ended, or until ctx ends.
func (s *Service) Passed(ctx context.Context, attemptID, container string) ports.FullLog {
	cp := s.copyFor(attemptID, container)
	if cp == nil {
		return ports.FullLog{}
	}
	if !waitFor(ctx, cp.passed) {
		return ports.FullLog{Location: s.bucket.Location(cp.key)}
	}
	return ports.FullLog{Location: s.bucket.Location(cp.key), ReadToEnd: cp.readToEnd, Printed: cp.printed}
}

// PassOver implements ports.LogCopies. The attempt's copies hold the pass
// from then on, so OpenFailedCopy opens its failed-log copy and Release
// deletes it; a container the attempt has a copy of already is not read
// again.
func (s *Service) PassOver(ctx context.Context, attemptID, job, container string, log io.Reader) ports.FullLog {
	cp := &copyOf{key: Key(job, attemptID, container), container: container, ended: make(chan struct{}),
		passed: make(chan struct{}), done: make(chan struct{})}
	s.mu.Lock()
	a := s.attempts[attemptID]
	if a == nil {
		a = &copies{byContainer: map[string]*copyOf{}}
		s.attempts[attemptID] = a
	}
	_, gone := s.released[attemptID]
	if earlier := a.byContainer[container]; earlier != nil || a.released || gone {
		s.mu.Unlock()
		if earlier != nil {
			return s.Passed(ctx, attemptID, container)
		}
		return ports.FullLog{}
	}
	a.byContainer[container] = cp
	s.mu.Unlock()
	defer close(cp.done)
	p := s.startPass(cp)
	_, err := io.Copy(p.pass, log)
	s.endPass(cp, p, err == nil)
	return ports.FullLog{ReadToEnd: cp.readToEnd, Printed: cp.printed}
}

// Copied implements ports.LogCopies: it waits until the pass over the log
// ended, then until the copy is done, or until ctx ends: the facts of a pass
// that ended go with a copy the bucket has not landed yet. A copy that waits
// in its log backup is sent once more, or, while the service's own loop sends it,
// waited for, before it answers.
func (s *Service) Copied(ctx context.Context, attemptID, container string) ports.FullLog {
	cp := s.copyFor(attemptID, container)
	if cp == nil {
		return ports.FullLog{}
	}
	location := s.bucket.Location(cp.key)
	if !waitFor(ctx, cp.passed) {
		return ports.FullLog{Location: location}
	}
	full := ports.FullLog{Location: location, ReadToEnd: cp.readToEnd, Printed: cp.printed}
	if !waitFor(ctx, cp.done) {
		return full
	}
	if cp.inBucket {
		full.Complete = cp.whole
		return full
	}
	if !cp.spooled {
		return full
	}
	for {
		err := s.upload(ctx, cp.key)
		if err == nil {
			full.Complete = cp.whole
			return full
		}
		if !errors.Is(err, errTaken) {
			return full
		}
		s.mu.Lock()
		landed := !s.waiting[cp.key] && !s.uploading[cp.key]
		s.mu.Unlock()
		if landed {
			full.Complete = cp.whole
			return full
		}
		select {
		case <-ctx.Done():
			return full
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// OpenFailedCopy implements ports.LogCopies: the failed-log copy of the
// attempt's container, once its pass ended.
func (s *Service) OpenFailedCopy(attemptID, container string) (io.ReadCloser, error) {
	cp := s.copyFor(attemptID, container)
	if cp == nil || !isClosed(cp.passed) || !cp.failedCopy {
		return nil, fmt.Errorf("the failed-log copy of container %s of attempt %s: %w", container, attemptID, ports.ErrLogNotFound)
	}
	return s.failed.Open(cp.key)
}

// copyFor returns the copy of the attempt's container, nil when it has none.
func (s *Service) copyFor(attemptID, container string) *copyOf {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a := s.attempts[attemptID]; a != nil {
		return a.byContainer[container]
	}
	return nil
}

// Release starts no copy of the attempt any more, and forgets it and deletes
// its failed-log copies once its copies are done; a log backup that waits for
// the bucket goes on to it.
func (s *Service) Release(attemptID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forget(attemptID)
	a := s.attempts[attemptID]
	if a == nil || a.released {
		return
	}
	a.released = true
	pending := slices.Collect(maps.Values(a.byContainer))
	go func() {
		for _, cp := range pending {
			<-cp.done
			if err := s.failed.Remove(cp.key); err != nil {
				s.logger.Warn("Deleting a failed-log copy in the worker's file folder failed; it is deleted when the worker starts again",
					"key", cp.key, "error", err)
			}
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.attempts, attemptID)
	}()
}

// forget remembers the attempt as released and drops those released more
// than releasedKeep ago. The caller holds s.mu.
func (s *Service) forget(attemptID string) {
	now := time.Now()
	for id, at := range s.released {
		if now.Sub(at) > releasedKeep {
			delete(s.released, id)
		}
	}
	s.released[attemptID] = now
}

// Problem is why the bucket cannot be written, nil while the last check
// passed and no write failed since.
func (s *Service) Problem() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.problem
}

// Result implements ports.Check: the check log_bucket, failed while Problem
// says why, with when it last ran or a write was refused.
func (s *Service) Result() checks.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.problem != nil {
		return checks.Fail(model.WorkerCheckLogBucket, s.problem.Error(), s.checkedAt)
	}
	return checks.Pass(model.WorkerCheckLogBucket, s.checkedAt)
}

// RunAgain implements ports.Check: Run runs the check again at once.
func (s *Service) RunAgain() {
	select {
	case s.again <- struct{}{}:
	default:
	}
}

// Changed implements ports.Check.
func (s *Service) Changed() <-chan struct{} { return s.changed }

// Run checks the bucket, then checks it again every CheckEvery while it
// fails, and sends each complete log backup to the bucket while it takes
// writes, those a worker that stopped left first, until ctx ends.
func (s *Service) Run(ctx context.Context) {
	s.check(ctx)
	tick := time.NewTicker(min(s.cfg.RetryWait, s.cfg.CheckEvery))
	defer tick.Stop()
	asked := false
	for {
		s.mu.Lock()
		failing, due := s.problem != nil, time.Since(s.failedAt) >= s.cfg.CheckEvery
		s.mu.Unlock()
		if asked || (failing && due) {
			s.check(ctx)
		}
		asked = false
		if s.Problem() == nil {
			s.uploadAll(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-s.wake:
		case <-s.again:
			asked = true
		}
	}
}

// check runs the bucket check and keeps its result.
func (s *Service) check(ctx context.Context) {
	cctx, cancel := context.WithTimeout(ctx, s.cfg.CheckTimeout)
	defer cancel()
	err := s.bucket.Check(cctx)
	if ctx.Err() != nil {
		return
	}
	if err != nil {
		s.logger.Error("The customer's bucket cannot be written; the worker is not ready and keeps log backups in its file folder",
			"check", string(model.WorkerCheckLogBucket), "problem", err.Error())
	}
	s.setProblem(err, true)
}

// setProblem keeps err as the check's problem, and signals a change when the
// problem changed or, ran being true, the check ran: a check that ran again
// shows its new time even when its result is the same.
func (s *Service) setProblem(err error, ran bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.problem
	s.problem, s.checkedAt = err, time.Now()
	if err != nil {
		s.failedAt = s.checkedAt
	}
	if ran || (before == nil) != (err == nil) || (before != nil && err != nil && before.Error() != err.Error()) {
		select {
		case s.changed <- struct{}{}:
		default:
		}
		if err == nil && before != nil {
			s.logger.Info("The customer's bucket takes writes again", "check", string(model.WorkerCheckLogBucket))
		}
	}
}

// uploadAll sends every log backup to the bucket, stopping at the first the
// bucket refuses; one another upload sends now is left to it.
func (s *Service) uploadAll(ctx context.Context) {
	s.mu.Lock()
	keys := slices.Sorted(maps.Keys(s.waiting))
	s.mu.Unlock()
	for _, k := range keys {
		if err := s.upload(ctx, k); err != nil && !errors.Is(err, errTaken) {
			return
		}
	}
}

// errTaken is upload's error for a key another upload holds, or that has no
// log backup waiting.
var errTaken = errors.New("no log backup of the log waits for the bucket")

// upload sends the log backup of key to the bucket and removes it from the
// file folder. A write the bucket refuses fails the bucket check, and the
// copy waits for the next try. One upload of a key runs at a time, and a
// newer log backup of the key that completed while this one went up stays,
// waiting for the bucket in its place: a follow completes its log backup
// and marks it waiting under s.mu (copyOut.end), where upload removes its
// own.
func (s *Service) upload(ctx context.Context, key string) error {
	s.mu.Lock()
	if !s.waiting[key] || s.uploading[key] {
		s.mu.Unlock()
		return errTaken
	}
	delete(s.waiting, key)
	s.uploading[key] = true
	s.mu.Unlock()
	err := s.uploadFile(ctx, key)
	s.mu.Lock()
	delete(s.uploading, key)
	if err != nil {
		if !errors.Is(err, ports.ErrLogNotFound) {
			s.waiting[key] = true
		}
		s.mu.Unlock()
		if errors.Is(err, ports.ErrLogNotFound) {
			return nil
		}
		if ctx.Err() == nil {
			s.setProblem(err, false)
		}
		return err
	}
	var removeErr error
	if !s.waiting[key] {
		removeErr = s.spool.Remove(key)
	}
	s.mu.Unlock()
	if removeErr != nil {
		s.logger.Warn("Removing a log backup from the worker's file folder failed; it is removed when the worker starts again", "key", key, "error", removeErr)
	}
	s.logger.Info("A log backup in the worker's file folder reached the customer's bucket", "location", s.bucket.Location(key))
	return nil
}

// uploadFile writes the log backup of key into the bucket.
func (s *Service) uploadFile(ctx context.Context, key string) error {
	r, err := s.spool.Open(key)
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	up, err := s.bucket.OpenUpload(ctx, key)
	if err != nil {
		return err
	}
	if _, err := io.Copy(up, r); err != nil {
		_ = up.Abort()
		return fmt.Errorf("write %s: %w", s.bucket.Location(key), err)
	}
	if err := up.Close(); err != nil {
		_ = up.Abort()
		return fmt.Errorf("land %s: %w", s.bucket.Location(key), err)
	}
	return nil
}

// follow follows cp's container's log from its first byte, in one pass, into
// an upload to the bucket and into the log's log backup in the worker's file
// folder. Once the bucket lands the log, the log backup is deleted. A write
// the bucket refuses, or a log it refuses to land, gives up the upload and
// fails the bucket check, and the follow goes on into the log backup alone,
// which waits in the file folder for the bucket once the log ended. A log
// backup the file folder refuses leaves the upload and the pass going on
// without it. The pass reads the log to its end whatever the bucket and the
// file folder do, and gives its facts as soon as it ended.
func (s *Service) follow(ctx context.Context, cp *copyOf) {
	defer close(cp.done)
	out := &copyOut{s: s, cp: cp, pass: s.startPass(cp)}
	if f, err := s.spool.Create(cp.key); err != nil {
		out.folderRefused(ctx, err)
	} else {
		out.backup = f
	}
	// The log backup is created before the upload opens, so a folder that
	// refused it is logged here, once the upload opened, or as part of a lost
	// log when the bucket refuses the upload too.
	if up, err := s.bucket.OpenUpload(ctx, cp.key); err != nil {
		out.bucketRefused(ctx, err)
	} else {
		out.upload = up
		if out.folderErr != nil && ctx.Err() == nil {
			out.goesWithoutBackup()
		}
	}
	whole := s.copyLog(ctx, cp, out)
	s.endPass(cp, out.pass, whole)
	out.end(ctx, whole)
}

// copyOut is where the follow of one log writes each byte it reads: the
// pass, the log backup in the worker's file folder and the upload to the
// bucket. A log backup or an upload that refuses a write is given up, nil
// from then on, and the follow goes on into the others.
type copyOut struct {
	s    *Service
	cp   *copyOf
	pass *passFile
	// backup is the log backup, and upload the upload, while they take the
	// log; folderErr and bucketErr are why each was given up.
	backup    ports.SpoolFile
	upload    ports.LogUpload
	folderErr error
	bucketErr error
}

// location is the address of the log in the bucket, which every log line of
// the copy names.
func (o *copyOut) location() string { return o.s.bucket.Location(o.cp.key) }

// write hands p to the pass, then to the log backup and the upload. A pass
// never fails a write, so every byte the bucket or the log backup holds was
// read by the pass too.
func (o *copyOut) write(ctx context.Context, p []byte) {
	_, _ = o.pass.pass.Write(p)
	if o.backup != nil {
		if _, err := o.backup.Write(p); err != nil {
			o.folderRefused(ctx, err)
		}
	}
	if o.upload != nil {
		if _, err := o.upload.Write(p); err != nil {
			o.bucketRefused(ctx, err)
		}
	}
}

// bucketRefused gives up the upload the bucket refused and fails the bucket
// check, unless ctx ended: the worker is stopping.
func (o *copyOut) bucketRefused(ctx context.Context, err error) {
	if o.upload != nil {
		_ = o.upload.Abort()
		o.upload = nil
	}
	o.bucketErr = err
	if ctx.Err() != nil {
		return
	}
	location := o.location()
	o.s.setProblem(fmt.Errorf("cannot write %s: %w", location, err), false)
	if o.backup == nil {
		o.lost()
		return
	}
	o.s.logger.Warn("The customer's bucket refused a log; the worker keeps its log backup in its file folder until the bucket takes it",
		"location", location, "error", err)
}

// folderRefused discards the log backup the file folder refused; the log
// goes on to the bucket without one, and is lost when the bucket refused it
// too.
func (o *copyOut) folderRefused(ctx context.Context, err error) {
	if o.backup != nil {
		_ = o.backup.Discard()
		o.backup = nil
	}
	o.folderErr = err
	switch {
	case ctx.Err() != nil:
	case o.bucketErr != nil:
		o.lost()
	case o.upload != nil:
		o.goesWithoutBackup()
	}
}

// goesWithoutBackup logs that the log goes on to the bucket with no log
// backup, which the file folder refused.
func (o *copyOut) goesWithoutBackup() {
	o.s.logger.Warn("The worker's file folder refused a log's log backup; the log goes on to the customer's bucket without one",
		"location", o.location(), "error", o.folderErr)
}

// lost logs that neither the bucket nor the file folder holds the log: its
// record says the bucket does not hold it whole.
func (o *copyOut) lost() {
	o.s.logger.Error("The customer's bucket and the worker's file folder both refused a log; it is lost, and its record says the bucket does not hold it whole",
		"location", o.location(), "bucket_error", o.bucketErr, "folder_error", o.folderErr)
}

// end lands the upload once the follow read the log, whole or not, and
// deletes the log backup; when the bucket refused the log, it keeps the log
// backup, complete, for the bucket. A worker that stops (ctx ended) keeps
// the log backup only of a log read whole: a worker that starts again
// follows the others from their first byte.
func (o *copyOut) end(ctx context.Context, whole bool) {
	s, cp := o.s, o.cp
	if o.upload != nil {
		err := o.upload.Close()
		if err == nil {
			cp.whole, cp.inBucket = whole, true
			o.discardBackup()
			if !whole && ctx.Err() == nil {
				s.logger.Warn("A container's log was gone before all of it was read; its full log in the customer's bucket is not complete",
					"location", o.location())
			}
			return
		}
		o.bucketRefused(ctx, err)
	}
	if o.backup == nil {
		return
	}
	if ctx.Err() != nil && !whole {
		o.discardBackup()
		return
	}
	// The log backup completes and waits for the bucket in one step under
	// s.mu, so an upload of an older log backup of the key that ends now
	// sees it waiting and leaves it.
	s.mu.Lock()
	err := o.backup.Complete()
	if err == nil {
		s.waiting[cp.key] = true
	}
	s.mu.Unlock()
	if err != nil {
		o.folderRefused(ctx, err)
		return
	}
	cp.whole, cp.spooled = whole, true
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// discardBackup deletes the log backup, which the log no longer needs.
func (o *copyOut) discardBackup() {
	if o.backup == nil {
		return
	}
	if err := o.backup.Discard(); err != nil {
		o.s.logger.Warn("Deleting a log backup from the worker's file folder failed; it is deleted when the worker starts again",
			"location", o.location(), "error", err)
	}
	o.backup = nil
}

// passFile is one pass over a container's log from its first byte: the
// attempt.Pass, and the file of its failed-log copy, nil when the file
// folder refused it, which the pass writes through buffered, a line at a time.
type passFile struct {
	pass     *attempt.Pass
	file     ports.SpoolFile
	buffered *bufio.Writer
}

// failedCopyBuffer is how much of the failed-log copy a pass gathers before
// it writes to the file folder.
const failedCopyBuffer = 32 << 10

// startPass starts a pass over cp's container's log from its first byte,
// whose failed-log copy replaces any the failed folder holds of the log. A
// copy the file folder refuses leaves the pass, which still finds the record's facts.
func (s *Service) startPass(cp *copyOf) *passFile {
	f, err := s.failed.Create(cp.key)
	if err != nil {
		s.logger.Warn("Keeping the failed-log copy of a log in the worker's file folder failed; an attempt that fails goes without it",
			"location", s.bucket.Location(cp.key), "error", err)
		return &passFile{pass: attempt.NewPass(io.Discard)}
	}
	buffered := bufio.NewWriterSize(f, failedCopyBuffer)
	return &passFile{pass: attempt.NewPass(buffered), file: f, buffered: buffered}
}

// endPass keeps on cp what p found, and whether it read the log to its end
// (readToEnd), and the failed-log copy p wrote once it is complete, and
// closes cp.passed.
func (s *Service) endPass(cp *copyOf, p *passFile, readToEnd bool) {
	defer close(cp.passed)
	printed, err := p.pass.End()
	cp.printed, cp.readToEnd = printed, readToEnd
	if p.file == nil {
		return
	}
	if err == nil {
		err = p.buffered.Flush()
	}
	if err == nil {
		err = p.file.Complete()
	}
	if err != nil {
		_ = p.file.Discard()
		s.logger.Warn("Writing the failed-log copy of a log in the worker's file folder failed; an attempt that fails goes without it",
			"location", s.bucket.Location(cp.key), "error", err)
		return
	}
	cp.failedCopy = true
}

// errReadsDisagree is the error of two reads in a row that found a log rotated
// in different ways: one of them ended before the log did.
var errReadsDisagree = errors.New("two reads of the container's log disagree on where it ends")

// copyBytes is how much of a log one read takes at most.
const copyBytes = 32 << 10

// copyLog writes cp's container's log, from its first byte, to out, until it
// read the log to its end (whole), the log is gone (not whole), or ctx ends:
// a write out refuses ends no read, so the pass reads the log to its end. A
// follow can end before its log does, whatever ended it, so a followed log
// that ended, broke, or whose follow Kubernetes cut, is opened again after
// EndWait, or as soon as a read shows the container ended, past the bytes
// written, and the log of a container a read showed ended is read without a
// follow, which Kubernetes can serve when it can follow no log: only such a
// read that brings nothing new tells the log's end, since one that brought
// something can have ended early too. The last bytes written must read the
// same in the reopened log, else the log is no longer the one the copy holds
// (Kubernetes rotated it, and serves only its newest file), and the copy ends
// there: whole when the container ended and the newest file ends as the copy
// does (logtail.EndsTheSame), else not whole. A read that ended early looks
// the same, so the copy ends on it only when two reads in a row say the same.
// A last read that goes on failing for LastReadWait ends the copy too, not
// whole, so the pass still gives the facts of what was read.
func (s *Service) copyLog(ctx context.Context, cp *copyOf, out *copyOut) (whole bool) {
	var written int64
	var tail logtail.Tail
	buf := make([]byte, copyBytes)
	warned := false
	// standing is how the last read that could tell found the log to stand to
	// the copy: GoesOn until one found it rotated.
	standing := logtail.GoesOn
	// failing is when a read of the ended container's log first failed since
	// the last one that read something new, zero while none did.
	var failing time.Time
	// waitToRetry waits before the log is opened again, and is false once the
	// ended container's log went on failing for LastReadWait or ctx ended.
	waitToRetry := func(follows bool, err error) bool {
		if !follows && failing.IsZero() {
			failing = time.Now()
		}
		if !follows && time.Since(failing) >= s.cfg.LastReadWait {
			s.logger.Warn("The log of a container that ended cannot be read to its end; the copy ends with what it holds, not complete",
				"location", s.bucket.Location(cp.key), "bytes", written, "error", err)
			return false
		}
		return s.pause(ctx, cp, follows)
	}
	for ctx.Err() == nil {
		follows := !isClosed(cp.ended)
		open := s.logs.ReadPodLog
		if follows {
			open = s.logs.FollowLog
		}
		log, err := open(ctx, cp.pod, cp.container)
		if errors.Is(err, ports.ErrLogGone) {
			return false
		}
		if err == nil && written > 0 {
			var at logtail.Standing
			at, err = tail.Stands(log, written)
			if err != nil || at != logtail.GoesOn {
				_ = log.Close()
			}
			before := standing
			if err == nil {
				standing = at
			}
			switch {
			case err != nil || at == logtail.GoesOn:
			case at == logtail.EndsTheSame && follows:
				// The copy goes to the log's end so far; only a read of the
				// ended container's log tells that nothing came after it.
				if !s.pause(ctx, cp, follows) {
					return false
				}
				continue
			case before == logtail.GoesOn:
				continue
			case at != before:
				err = errReadsDisagree
			case at == logtail.EndsTheSame:
				return true
			default:
				s.logger.Warn("A container's log no longer starts as its copy does (Kubernetes rotated it); the copy ends here, not complete",
					"location", s.bucket.Location(cp.key), "bytes", written)
				return false
			}
		}
		if err != nil {
			if !waitToRetry(follows, err) {
				return false
			}
			continue
		}
		start := written
		for {
			n, rerr := log.Read(buf)
			if n > 0 {
				out.write(ctx, buf[:n])
				written += int64(n)
				failing = time.Time{}
				_, _ = tail.Write(buf[:n])
			}
			if rerr == nil {
				continue
			}
			_ = log.Close()
			if errors.Is(rerr, io.EOF) && !follows {
				if written == start {
					return true
				}
				break
			}
			if errors.Is(rerr, ports.ErrFollowCut) && !warned {
				warned = true
				s.logger.Warn("Kubernetes stopped following a container's log early; the worker opens the log again until it holds all of it. The pod's machine may have no inotify instance left (fs.inotify.max_user_instances)",
					"location", s.bucket.Location(cp.key), "pod", cp.pod)
			}
			if !waitToRetry(follows, rerr) {
				return false
			}
			break
		}
	}
	return false
}

// pause waits EndWait before a log is opened again, or, after a follow
// (follows), until a read shows the container ended, when that is sooner: the
// log can then be read without a follow. It returns false when ctx ended.
func (s *Service) pause(ctx context.Context, cp *copyOf, follows bool) bool {
	var ended <-chan struct{}
	if follows {
		ended = cp.ended
	}
	select {
	case <-ctx.Done():
		return false
	case <-ended:
		return true
	case <-time.After(s.cfg.EndWait):
		return true
	}
}

// waitFor waits until c is closed or ctx ends, and reports whether c is
// closed: a closed c counts though ctx ended too.
func waitFor(ctx context.Context, c chan struct{}) bool {
	if isClosed(c) {
		return true
	}
	select {
	case <-c:
		return true
	case <-ctx.Done():
		return isClosed(c)
	}
}

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
