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
// into the worker's file folder (the failed folder), so no read of the log at
// the attempt's end is needed, and no whole copy of it is held in memory. The
// failed-log copies are deleted once the attempt is released, and the ones a
// worker that stopped left when it starts again.
//
// While the bucket refuses writes, the copy is given up, the log is read
// again from its first byte into a log backup in the worker's file folder
// (ports.LogSpool), with a new pass, and the bucket check fails, so the
// worker is not ready and takes no new Run. The check runs again every
// CheckEvery; once it passes, every log backup goes to the bucket and leaves
// the file folder. A log backup a worker left when it stopped goes to the
// bucket when the worker starts again.
package bucketlogs

import (
	"bufio"
	"bytes"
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
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config is how the service waits.
type Config struct {
	// EndWait is how long a copy whose followed log ended waits for a read
	// that shows its container ended before it opens the log again. Default
	// 5 seconds.
	EndWait time.Duration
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
	// onDisk are the keys whose complete log backup waits for the bucket, and
	// uploading those an upload sends to the bucket now.
	onDisk    map[string]bool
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
	// done is closed once the copy is in the bucket, on the disk, or lost,
	// after passed; whole, inBucket and spooled then say how.
	done     chan struct{}
	whole    bool
	inBucket bool
	spooled  bool
}

// New returns a Service that follows logs with logs and writes them into
// bucket, keeping them on spool while bucket refuses writes, and the
// failed-log copy of each in failed. It deletes every failed-log copy failed
// holds, which a worker that stopped left: a pass that needs one writes it
// again. It deletes them before it returns, so before any pass of its own
// writes one.
func New(cfg Config, logs ports.LogFollower, bucket ports.LogBucket, spool, failed ports.LogSpool, logger *slog.Logger) *Service {
	s := &Service{cfg: cfg.withDefaults(), logs: logs, bucket: bucket, spool: spool, failed: failed, logger: logger, problem: errNotChecked,
		attempts: map[string]*copies{}, released: map[string]time.Time{}, onDisk: map[string]bool{}, uploading: map[string]bool{},
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1), again: make(chan struct{}, 1)}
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
			if cp == nil {
				if c.StartedAt == nil {
					continue
				}
				cp = &copyOf{key: Key(job, attemptID, c.Name), pod: p.Name, container: c.Name, ended: make(chan struct{}),
					passed: make(chan struct{}), done: make(chan struct{})}
				a.byContainer[c.Name] = cp
				go s.follow(ctx, cp)
			}
			if c.Terminated && cp.pod == p.Name && !isClosed(cp.ended) {
				close(cp.ended)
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
// on the disk is sent once more, or, while the service's own loop sends it,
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
		landed := !s.onDisk[cp.key] && !s.uploading[cp.key]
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
// its failed-log copies once its copies are done; a copy still on the disk
// goes on to the bucket.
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
// fails, and sends each log backup to the bucket while it takes writes, until
// ctx ends. It first takes up the log backups a worker that stopped left.
func (s *Service) Run(ctx context.Context) {
	keys, err := s.spool.Complete()
	if err != nil {
		s.logger.Error("Listing the log backups in the worker's file folder failed; they stay there", "error", err)
	}
	s.mu.Lock()
	for _, k := range keys {
		s.onDisk[k] = true
	}
	s.mu.Unlock()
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

// uploadAll sends every log backup to the bucket, stopping at the first that
// fails.
func (s *Service) uploadAll(ctx context.Context) {
	s.mu.Lock()
	keys := slices.Sorted(maps.Keys(s.onDisk))
	s.mu.Unlock()
	for _, k := range keys {
		if err := s.upload(ctx, k); err != nil {
			return
		}
	}
}

// errTaken is upload's error for a key another upload holds, or that has no
// log backup waiting.
var errTaken = errors.New("no log backup of the log waits for the bucket")

// upload sends the log backup of key to the bucket and removes it from the
// file folder. A write the bucket refuses fails the bucket check, and the
// copy waits for the next try.
func (s *Service) upload(ctx context.Context, key string) error {
	s.mu.Lock()
	if !s.onDisk[key] {
		s.mu.Unlock()
		return errTaken
	}
	delete(s.onDisk, key)
	s.uploading[key] = true
	s.mu.Unlock()
	err := s.uploadFile(ctx, key)
	s.mu.Lock()
	delete(s.uploading, key)
	if err != nil && !errors.Is(err, ports.ErrLogNotFound) {
		s.onDisk[key] = true
	}
	s.mu.Unlock()
	if errors.Is(err, ports.ErrLogNotFound) {
		return nil
	}
	if err != nil {
		if ctx.Err() == nil {
			s.setProblem(err, false)
		}
		return err
	}
	if err := s.spool.Remove(key); err != nil {
		s.logger.Warn("Removing a log backup from the worker's file folder failed; it is removed when the worker starts again", "key", key, "error", err)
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

// follow writes cp's container's log into the bucket; when the bucket
// refuses it, onto the disk. The pass over the log gives its facts as soon as
// it read the log, whatever becomes of the copy.
func (s *Service) follow(ctx context.Context, cp *copyOf) {
	defer close(cp.done)
	defer func() {
		if !isClosed(cp.passed) {
			close(cp.passed)
		}
	}()
	up, err := s.bucket.OpenUpload(ctx, cp.key)
	if err == nil {
		p := s.startPass(cp)
		whole, werr := s.copyLog(ctx, cp, up, p)
		if werr == nil {
			s.endPass(cp, p, whole)
			if err = up.Close(); err == nil {
				cp.whole, cp.inBucket = whole, true
				if !whole && ctx.Err() == nil {
					s.logger.Warn("A container's log was gone before all of it was read; its full log in the customer's bucket is not complete",
						"location", s.bucket.Location(cp.key))
				}
				return
			}
		} else {
			err = werr
			p.discard()
		}
		_ = up.Abort()
	}
	if ctx.Err() != nil {
		return
	}
	s.logger.Warn("The customer's bucket refused a log; the worker keeps a log backup of it in its file folder until the bucket takes it",
		"location", s.bucket.Location(cp.key), "error", err)
	s.setProblem(fmt.Errorf("cannot write %s: %w", s.bucket.Location(cp.key), err), false)
	s.toDisk(ctx, cp)
}

// toDisk writes cp's container's log, from its first byte, onto the disk,
// where it waits for the bucket. Unless a pass over the log ended already, a
// new pass reads it too, and reads it to its end even when the disk refuses
// the copy, so the record has its facts.
func (s *Service) toDisk(ctx context.Context, cp *copyOf) {
	var p *passFile
	if !isClosed(cp.passed) {
		p = s.startPass(cp)
	}
	f, err := s.spool.Create(cp.key)
	if err != nil {
		s.logger.Error("Keeping a log backup in the worker's file folder failed; the customer's bucket will not hold it",
			"location", s.bucket.Location(cp.key), "error", err)
		if p != nil {
			whole, _ := s.copyLog(ctx, cp, io.Discard, p)
			s.endPass(cp, p, whole)
		}
		return
	}
	// With a pass, the log is read to its end though the disk refuses the
	// copy; with none, a refused write ends the read.
	var disk io.Writer = f
	sticky := &firstError{w: f}
	if p != nil {
		disk = sticky
	}
	whole, err := s.copyLog(ctx, cp, disk, p)
	if p != nil {
		s.endPass(cp, p, whole)
		err = sticky.err
	}
	if err != nil || ctx.Err() != nil {
		_ = f.Discard()
		if err != nil {
			s.logger.Error("Writing a log backup in the worker's file folder failed; the customer's bucket will not hold it",
				"location", s.bucket.Location(cp.key), "error", err)
		}
		return
	}
	if err := f.Complete(); err != nil {
		s.logger.Error("Keeping a log backup in the worker's file folder failed; the customer's bucket will not hold it",
			"location", s.bucket.Location(cp.key), "error", err)
		return
	}
	cp.whole, cp.spooled = whole, true
	s.mu.Lock()
	s.onDisk[cp.key] = true
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// firstError writes to w until a write fails, then takes every write
// without writing it and keeps the first error, so a log goes on being read
// for its pass after the disk refused its copy.
type firstError struct {
	w   io.Writer
	err error
}

func (f *firstError) Write(p []byte) (int, error) {
	if f.err == nil {
		if _, err := f.w.Write(p); err != nil {
			f.err = err
		}
	}
	return len(p), nil
}

// passFile is one pass over a container's log from its first byte: the
// attempt.Pass, and the file of its failed-log copy, nil when the disk
// refused it, which the pass writes through buffered, a line at a time.
type passFile struct {
	pass     *attempt.Pass
	file     ports.SpoolFile
	buffered *bufio.Writer
}

// failedCopyBuffer is how much of the failed-log copy a pass gathers before
// it writes to the disk.
const failedCopyBuffer = 32 << 10

// startPass starts a pass over cp's container's log from its first byte,
// whose failed-log copy replaces any the failed folder holds of the log. A
// copy the disk refuses leaves the pass, which still finds the record's facts.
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

// discard drops the failed-log copy of a pass that did not end.
func (p *passFile) discard() {
	if p.file != nil {
		_ = p.file.Discard()
	}
}

// copyBytes is how much of a log one read takes at most.
const copyBytes = 32 << 10

// resumeCheckBytes is how many of the last bytes written a copy that opens
// its log again compares with the log, to tell that the log still starts as
// the copy does.
const resumeCheckBytes = 4 << 10

// copyLog writes cp's container's log, from its first byte, to w and, when
// it is not nil, to p, until the log ends once a read showed the container
// ended (whole), the log is gone (not whole), ctx ends, or a write to w fails
// (its error). A followed log
// that ends before a read shows its container ended, or that breaks, is
// opened again after EndWait, past the bytes written: the last bytes written
// must read the same in the reopened log, else the log is no longer the one
// the copy holds (Kubernetes rotated it, and serves only its newest file), and
// the copy ends there, not whole.
func (s *Service) copyLog(ctx context.Context, cp *copyOf, w io.Writer, p *passFile) (whole bool, writeErr error) {
	var written int64
	var tail []byte
	buf := make([]byte, copyBytes)
	for ctx.Err() == nil {
		log, err := s.logs.FollowLog(ctx, cp.pod, cp.container)
		if errors.Is(err, ports.ErrLogGone) {
			return false, nil
		}
		if err == nil && written > 0 {
			if same, rerr := resumes(log, written, tail); rerr != nil || !same {
				_ = log.Close()
				if rerr == nil {
					s.logger.Warn("A container's log no longer starts as its copy does (Kubernetes rotated it); the copy ends here, not complete",
						"location", s.bucket.Location(cp.key), "bytes", written)
					return false, nil
				}
				err = rerr
			}
		}
		if err != nil {
			if !s.pause(ctx, cp, false) {
				return false, nil
			}
			continue
		}
		for {
			n, rerr := log.Read(buf)
			if n > 0 {
				// A pass never fails a write. It reads the bytes before w
				// takes them, so bytes w holds were read by the pass too.
				if p != nil {
					_, _ = p.pass.Write(buf[:n])
				}
				if _, err := w.Write(buf[:n]); err != nil {
					_ = log.Close()
					return false, err
				}
				written += int64(n)
				tail = append(tail, buf[:n]...)
				if len(tail) > resumeCheckBytes {
					tail = append(tail[:0], tail[len(tail)-resumeCheckBytes:]...)
				}
			}
			if rerr == nil {
				continue
			}
			_ = log.Close()
			if errors.Is(rerr, io.EOF) && isClosed(cp.ended) {
				return true, nil
			}
			if !s.pause(ctx, cp, errors.Is(rerr, io.EOF)) {
				return isClosed(cp.ended) && errors.Is(rerr, io.EOF), nil
			}
			break
		}
	}
	return false, nil
}

// resumes reads log, opened again, up to written bytes and reports whether
// its last len(tail) bytes are tail: the log still starts as the copy does.
// A log that ends before written bytes does not; an error is a read that
// failed, to try again.
func resumes(log io.Reader, written int64, tail []byte) (bool, error) {
	skip := written - int64(len(tail))
	if _, err := io.CopyN(io.Discard, log, skip); err != nil {
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		return false, err
	}
	got := make([]byte, len(tail))
	if _, err := io.ReadFull(log, got); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return false, nil
		}
		return false, err
	}
	return bytes.Equal(got, tail), nil
}

// pause waits EndWait before a log is opened again, or less when a read
// shows the container ended after a log that reached its end (eof). It
// returns false when ctx ended.
func (s *Service) pause(ctx context.Context, cp *copyOf, eof bool) bool {
	var ended <-chan struct{}
	if eof {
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
