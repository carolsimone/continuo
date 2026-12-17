// Package bucketlogs writes the full log of every container of the worker's
// attempts into the customer's bucket as the container prints it, and checks
// that the bucket takes writes (start-up check 6).
//
// The owner of the attempts hands the service every read of an attempt's Job
// (Seen). Each container of the recipe that started, the worker's own stage
// steps left out, gets one copy: the service follows the container's log
// from its first byte and writes it to an upload of the object
// <job>/<attempt>/<container>.log under the worker's prefix, which the
// object store sends up in parts as it grows and lands whole once the
// container ended. The log is already masked: mask masks it inside the pod.
//
// While the bucket refuses writes, the copy is given up, the log is read
// again from its first byte onto the worker's own disk (ports.LogSpool), and
// the bucket check fails, so the worker is not ready and takes no new Run.
// The check runs again every CheckEvery; once it passes, every disk copy goes
// to the bucket and leaves the disk. A disk copy a worker left when it
// stopped goes to the bucket when the worker starts again.
package bucketlogs

import (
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
	// RetryWait is how often the disk copies are tried again while the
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
	logger *slog.Logger

	mu       sync.Mutex
	attempts map[string]*copies
	// released are the attempts released, with when, so a read taken before
	// the release starts no copy; each is kept for releasedKeep.
	released map[string]time.Time
	// onDisk are the keys whose complete disk copy waits for the bucket, and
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
	// done is closed once the copy is in the bucket, on the disk, or lost;
	// whole, inBucket and spooled then say how.
	done     chan struct{}
	whole    bool
	inBucket bool
	spooled  bool
}

// New returns a Service that follows logs with logs and writes them into
// bucket, keeping them on spool while bucket refuses writes.
func New(cfg Config, logs ports.LogFollower, bucket ports.LogBucket, spool ports.LogSpool, logger *slog.Logger) *Service {
	return &Service{cfg: cfg.withDefaults(), logs: logs, bucket: bucket, spool: spool, logger: logger, problem: errNotChecked,
		attempts: map[string]*copies{}, released: map[string]time.Time{}, onDisk: map[string]bool{}, uploading: map[string]bool{},
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1), again: make(chan struct{}, 1)}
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
					done: make(chan struct{})}
				a.byContainer[c.Name] = cp
				go s.follow(ctx, cp)
			}
			if c.Terminated && cp.pod == p.Name && !isClosed(cp.ended) {
				close(cp.ended)
			}
		}
	}
}

// Copied implements ports.LogCopies: it waits until the copy is done or ctx
// ends. A copy that waits on the disk is sent once more, or, while the
// service's own loop sends it, waited for, before it answers.
func (s *Service) Copied(ctx context.Context, attemptID, container string) (string, bool) {
	s.mu.Lock()
	var cp *copyOf
	if a := s.attempts[attemptID]; a != nil {
		cp = a.byContainer[container]
	}
	s.mu.Unlock()
	if cp == nil {
		return "", false
	}
	location := s.bucket.Location(cp.key)
	select {
	case <-cp.done:
	case <-ctx.Done():
		return location, false
	}
	if cp.inBucket {
		return location, cp.whole
	}
	if !cp.spooled {
		return location, false
	}
	for {
		err := s.upload(ctx, cp.key)
		if err == nil {
			return location, cp.whole
		}
		if !errors.Is(err, errTaken) {
			return location, false
		}
		s.mu.Lock()
		landed := !s.onDisk[cp.key] && !s.uploading[cp.key]
		s.mu.Unlock()
		if landed {
			return location, cp.whole
		}
		select {
		case <-ctx.Done():
			return location, false
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Release starts no copy of the attempt any more and forgets it once its
// copies are done; a copy still on the disk goes on to the bucket.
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
// fails, and sends each disk copy to the bucket while it takes writes, until
// ctx ends. It first takes up the disk copies a worker that stopped left.
func (s *Service) Run(ctx context.Context) {
	keys, err := s.spool.Complete()
	if err != nil {
		s.logger.Error("Listing the logs kept on the worker's disk failed; they stay there", "error", err)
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
		s.logger.Error("The customer's bucket cannot be written; the worker is not ready and keeps logs on its own disk",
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

// uploadAll sends every disk copy to the bucket, stopping at the first that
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
// disk copy waiting.
var errTaken = errors.New("no disk copy of the log waits for the bucket")

// upload sends the disk copy of key to the bucket and removes it from the
// disk. A write the bucket refuses fails the bucket check, and the copy waits
// for the next try.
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
		s.logger.Warn("Removing a log from the worker's disk failed; it is removed when the worker starts again", "key", key, "error", err)
	}
	s.logger.Info("A log kept on the worker's disk reached the customer's bucket", "location", s.bucket.Location(key))
	return nil
}

// uploadFile writes the disk copy of key into the bucket.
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
// refuses it, onto the disk.
func (s *Service) follow(ctx context.Context, cp *copyOf) {
	defer close(cp.done)
	up, err := s.bucket.OpenUpload(ctx, cp.key)
	if err == nil {
		whole, werr := s.copyLog(ctx, cp, up)
		if werr == nil {
			if err = up.Close(); err == nil {
				cp.whole, cp.inBucket = whole, true
				if !whole && ctx.Err() == nil {
					s.logger.Warn("A container's log was gone before all of it was read; its copy in the customer's bucket is not complete",
						"location", s.bucket.Location(cp.key))
				}
				return
			}
		} else {
			err = werr
		}
		_ = up.Abort()
	}
	if ctx.Err() != nil {
		return
	}
	s.logger.Warn("The customer's bucket refused a log; the worker keeps it on its own disk until the bucket takes it",
		"location", s.bucket.Location(cp.key), "error", err)
	s.setProblem(fmt.Errorf("cannot write %s: %w", s.bucket.Location(cp.key), err), false)
	s.toDisk(ctx, cp)
}

// toDisk writes cp's container's log, from its first byte, onto the disk,
// where it waits for the bucket.
func (s *Service) toDisk(ctx context.Context, cp *copyOf) {
	f, err := s.spool.Create(cp.key)
	if err != nil {
		s.logger.Error("Keeping a log on the worker's disk failed; the customer's bucket will not hold it",
			"location", s.bucket.Location(cp.key), "error", err)
		return
	}
	whole, err := s.copyLog(ctx, cp, f)
	if err != nil || ctx.Err() != nil {
		_ = f.Discard()
		if err != nil {
			s.logger.Error("Writing a log on the worker's disk failed; the customer's bucket will not hold it",
				"location", s.bucket.Location(cp.key), "error", err)
		}
		return
	}
	if err := f.Complete(); err != nil {
		s.logger.Error("Keeping a log on the worker's disk failed; the customer's bucket will not hold it",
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

// copyBytes is how much of a log one read takes at most.
const copyBytes = 32 << 10

// resumeCheckBytes is how many of the last bytes written a copy that opens
// its log again compares with the log, to tell that the log still starts as
// the copy does.
const resumeCheckBytes = 4 << 10

// copyLog writes cp's container's log, from its first byte, to w, until the
// log ends once a read showed the container ended (whole), the log is gone
// (not whole), ctx ends, or a write to w fails (its error). A followed log
// that ends before a read shows its container ended, or that breaks, is
// opened again after EndWait, past the bytes written: the last bytes written
// must read the same in the reopened log, else the log is no longer the one
// the copy holds (Kubernetes rotated it, and serves only its newest file), and
// the copy ends there, not whole.
func (s *Service) copyLog(ctx context.Context, cp *copyOf, w io.Writer) (whole bool, writeErr error) {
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

func isClosed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
