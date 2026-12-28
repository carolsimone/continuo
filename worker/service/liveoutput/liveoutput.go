// Package liveoutput sends what the containers of the worker's attempts print
// to execution-controller while they print it, so the people who watch an
// attempt see each line as it appears.
//
// The owner of the attempts hands the service every read of an attempt's Job
// (Seen). Each container of the recipe that started gets one follower, which
// follows the container's log and sends it on an Output call of its own: the
// first message names the container, each next one carries the next bytes it
// read with their byte position in the container's output, and the last says
// how the container ended. execution-controller answers the first message
// with how many bytes it holds already, so a follower that opens a new call
// (after a dropped connection, or in a worker that started again) sends from
// that position on, and holds the chunk a dropped call did not send until it
// is sent. A follower reads the log only as fast as it can send, so the
// output waits in the pod's log file, never in the worker's memory.
//
// The worker's own steps, stage-in and stage-out, are not followed.
package liveoutput

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/protocol"
	"github.com/carolsimone/continuo/worker/service/logtail"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config is how the service waits.
type Config struct {
	// RetryWait is the first wait before a follower opens a new Output call
	// after one failed; each failure in a row doubles it, up to RetryMaxWait.
	RetryWait    time.Duration
	RetryMaxWait time.Duration
	// EndWait is how long a follower whose followed log ended or was cut waits
	// for a read that shows its container ended before it opens the log again.
	EndWait time.Duration
	// LastReadWait is how long a follower goes on trying to read the log of an
	// ended container whose reads fail with nothing new, before it sends the
	// container's end without what the log may still hold: within ReleaseWait,
	// so the end is sent before the follower is stopped.
	LastReadWait time.Duration
	// ReleaseWait is how long the followers of a released attempt may go on
	// sending what their containers printed before they are stopped.
	ReleaseWait time.Duration
}

func (c Config) withDefaults() Config {
	if c.RetryWait <= 0 {
		c.RetryWait = time.Second
	}
	if c.RetryMaxWait <= 0 {
		c.RetryMaxWait = 15 * time.Second
	}
	if c.EndWait <= 0 {
		c.EndWait = 5 * time.Second
	}
	if c.LastReadWait <= 0 {
		c.LastReadWait = 30 * time.Second
	}
	if c.ReleaseWait <= 0 {
		c.ReleaseWait = time.Minute
	}
	return c
}

// Service follows the containers of the worker's attempts; it implements
// ports.LiveOutput.
type Service struct {
	cfg    Config
	logs   ports.LogFollower
	sender ports.OutputSender
	logger *slog.Logger

	mu       sync.Mutex
	attempts map[string]*followed
	// released are the attempts released and no longer followed, with when,
	// so a read taken before the release starts no follower; each is kept
	// for releasedKeep.
	released map[string]time.Time
}

// releasedKeep is how long a released attempt is remembered after its
// followers stopped: far longer than a read the owner took before the
// release takes to arrive.
const releasedKeep = 10 * time.Minute

var _ ports.LiveOutput = (*Service)(nil)

// followed is one attempt whose containers the service follows.
type followed struct {
	ctx    context.Context
	cancel context.CancelFunc
	// containers are the attempt's followers, by pod and container.
	containers map[string]*follower
	// running counts the followers that have not returned.
	running sync.WaitGroup
	// released is true once the owner released the attempt: no follower
	// starts any more.
	released bool
}

// follower is one container of an attempt the service follows.
type follower struct {
	attempt, pod, container string
	startedAt               time.Time
	// ended is closed once a read showed the container ended; end then says
	// how.
	ended chan struct{}
	end   protocol.OutputEnd
}

// New returns a Service that follows logs with logs and sends on sender.
func New(cfg Config, logs ports.LogFollower, sender ports.OutputSender, logger *slog.Logger) *Service {
	return &Service{cfg: cfg.withDefaults(), logs: logs, sender: sender, logger: logger, attempts: map[string]*followed{},
		released: map[string]time.Time{}}
}

// Seen starts a follower for each container of the recipe obs shows started
// that has none, and tells each follower whose container obs shows ended how
// it ended. The followers run until their container's end is sent or the
// attempt is released; ctx bounds them all.
func (s *Service) Seen(ctx context.Context, attemptID string, obs attempt.Observation) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, gone := s.released[attemptID]; gone {
		return
	}
	f := s.attempts[attemptID]
	if f != nil && f.released {
		return
	}
	if f == nil {
		fctx, cancel := context.WithCancel(ctx)
		f = &followed{ctx: fctx, cancel: cancel, containers: map[string]*follower{}}
		s.attempts[attemptID] = f
	}
	for _, p := range obs.Pods {
		for _, c := range append(append([]attempt.Container{}, p.Inits...), p.Main) {
			if c.Name == "" || c.Name == recipe.StageInContainer || c.Name == recipe.StageOutContainer {
				continue
			}
			key := p.Name + "/" + c.Name
			fl := f.containers[key]
			first := fl == nil
			if first {
				if c.StartedAt == nil {
					continue
				}
				fl = &follower{attempt: attemptID, pod: p.Name, container: c.Name, startedAt: *c.StartedAt, ended: make(chan struct{})}
				f.containers[key] = fl
			}
			if c.Terminated && !closed(fl.ended) {
				fl.end = protocol.OutputEnd{ExitCode: c.ExitCode, Reason: c.Reason}
				if c.FinishedAt != nil {
					fl.end.FinishedAt = *c.FinishedAt
				}
				close(fl.ended)
			}
			if first {
				// The follower starts with the end already told, so the log of
				// a container that ended is read and never followed.
				f.running.Add(1)
				go func() {
					defer f.running.Done()
					s.follow(f.ctx, fl)
				}()
			}
		}
	}
}

// Release starts no follower of the attempt any more, and lets the ones it
// has send what their containers printed, and their ends, for ReleaseWait at
// most, then stops them.
func (s *Service) Release(attemptID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := s.attempts[attemptID]
	if f == nil {
		s.forget(attemptID)
		return
	}
	if f.released {
		return
	}
	f.released = true
	go func() {
		done := make(chan struct{})
		go func() {
			f.running.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(s.cfg.ReleaseWait):
		}
		f.cancel()
		<-done
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.attempts, attemptID)
		s.forget(attemptID)
	}()
}

// forget remembers the attempt as released, and drops those released more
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

func closed(c chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// errGiveUp ends a follower that has nothing more it can send.
var errGiveUp = errors.New("nothing more can be sent")

// errNothingToAdd is the error of an ended container's log that does not go on
// from what was sent: Kubernetes rotated it, and serves only its newest file,
// so nothing in it can be placed past what was sent.
var errNothingToAdd = errors.New("the ended container's log does not go on from what was sent")

// position is where a follower stands in its container's log: the open log
// stream, whether it follows the log (its end then says nothing of the log's
// end), the position it was opened at, how many bytes of the log it has read
// and the last of them, the chunk it read and has not sent yet, at its
// position, and how many chunks it has sent in all.
type position struct {
	log       io.ReadCloser
	follows   bool
	from      uint64
	read      uint64
	tail      logtail.Tail
	pending   []byte
	pendingAt uint64
	sent      uint64
	// failing is when a read of the ended container's log first failed since
	// the last one that read something new, zero while none did.
	failing time.Time
}

// follow sends fl's container's output on Output calls until its end is
// stored, execution-controller refuses or holds its end, its log is gone, or
// ctx ends.
func (s *Service) follow(ctx context.Context, fl *follower) {
	var pos position
	defer func() {
		if pos.log != nil {
			_ = pos.log.Close()
		}
	}()
	wait := s.cfg.RetryWait
	for ctx.Err() == nil {
		call, opened, err := s.sender.OpenOutput(ctx, fl.attempt, fl.container, fl.startedAt)
		if err == nil {
			if opened.Refused != "" {
				s.logger.Warn("execution-controller refused the attempt's live output; it is not sent",
					"attempt", fl.attempt, "container", fl.container, "reason", opened.Refused)
				call.Close()
				return
			}
			if opened.Ended {
				call.Close()
				return
			}
			sentBefore := pos.sent
			err = s.send(ctx, fl, call, opened.StoredUpTo, &pos)
			call.Close()
			if err == nil || errors.Is(err, errGiveUp) {
				return
			}
			if pos.sent > sentBefore {
				// The call carried output before it broke: the next one
				// waits the shortest time again.
				wait = s.cfg.RetryWait
			}
		}
		if ctx.Err() != nil {
			return
		}
		s.logger.Debug("Sending the attempt's live output failed; opening a new call",
			"attempt", fl.attempt, "container", fl.container, "error", err, "wait", wait)
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = min(2*wait, s.cfg.RetryMaxWait)
	}
}

// send sends fl's output on call from storedUpTo, the position
// execution-controller holds, until the container's end. When storedUpTo lies
// inside the chunk the last call could not send, it sends the rest of that
// chunk; when it lies anywhere else behind what the follower read (chunks a
// dropped connection lost after gRPC queued them), it reads the log again from
// storedUpTo; when it lies ahead (an earlier worker process sent more), it
// skips to it. Then it sends each chunk it reads from the log. A followed log
// that ends, or whose follow Kubernetes cut, is opened again at the position
// read, and a log that breaks ends the call, so the next one opens it again: a
// follow can end before the log does, whatever ended it, so the container's
// end is sent only once a read showed the container ended and the log, opened
// after that without a follow, brought nothing new, or endOrGiveUp gave up on
// it. Such a read that brought something can have ended early too, so the log
// is opened again at once.
func (s *Service) send(ctx context.Context, fl *follower, call ports.OutputCall, storedUpTo uint64, pos *position) error {
	pending := pos.pending
	pos.pending = nil
	switch {
	case pending != nil && storedUpTo >= pos.pendingAt && storedUpTo < pos.pendingAt+uint64(len(pending)):
		rest, at := pending[storedUpTo-pos.pendingAt:], storedUpTo
		if err := call.Send(at, rest); err != nil {
			pos.pending, pos.pendingAt = rest, at
			return err
		}
		pos.sent++
	case pos.log != nil && storedUpTo < pos.read:
		_ = pos.log.Close()
		pos.log = nil
	case pos.log != nil && storedUpTo > pos.read:
		if err := skip(pos, storedUpTo); err != nil {
			_ = pos.log.Close()
			pos.log = nil
		}
	}
	if pos.log == nil {
		if err := s.open(ctx, fl, pos, storedUpTo); err != nil {
			return s.endOrGiveUp(fl, call, pos, err)
		}
	}
	buf := make([]byte, workerprotocol.OutputChunkBytes)
	for {
		n, readErr := pos.log.Read(buf)
		if ctx.Err() != nil {
			// Released: what was read last is not sent.
			return ctx.Err()
		}
		if n > 0 {
			pos.pending, pos.pendingAt = append([]byte(nil), buf[:n]...), pos.read
			pos.read += uint64(n)
			_, _ = pos.tail.Write(buf[:n])
			pos.failing = time.Time{}
			if err := call.Send(pos.pendingAt, pos.pending); err != nil {
				return err
			}
			pos.pending = nil
			pos.sent++
		}
		if readErr == nil {
			continue
		}
		atEnd := errors.Is(readErr, io.EOF)
		if atEnd && !pos.follows && pos.read == pos.from {
			return call.End(fl.end)
		}
		_ = pos.log.Close()
		pos.log = nil
		if !atEnd && !errors.Is(readErr, ports.ErrFollowCut) {
			// It is opened again on a new call, which waits first.
			return s.endOrGiveUp(fl, call, pos, fmt.Errorf("read the container's log: %w", readErr))
		}
		select {
		case <-fl.ended:
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.cfg.EndWait):
		}
		if err := s.open(ctx, fl, pos, pos.read); err != nil {
			return s.endOrGiveUp(fl, call, pos, err)
		}
	}
}

// endOrGiveUp answers a log that could not be opened again or broke: the
// container's end is sent when a read showed it and the log is gone, does not
// go on from what was sent, or went on failing for LastReadWait, the follower
// gives up on a log that is gone before, and any other failure is returned, to
// try again on a new call.
func (s *Service) endOrGiveUp(fl *follower, call ports.OutputCall, pos *position, err error) error {
	if errors.Is(err, errNothingToAdd) {
		return call.End(fl.end)
	}
	if !errors.Is(err, ports.ErrLogGone) {
		if !closed(fl.ended) {
			return err
		}
		if pos.failing.IsZero() {
			pos.failing = time.Now()
		}
		if time.Since(pos.failing) < s.cfg.LastReadWait {
			return err
		}
		s.logger.Warn("The log of a container that ended cannot be read to its end; its live output ends with what was sent",
			"attempt", fl.attempt, "container", fl.container, "bytes", pos.read, "error", err)
		return call.End(fl.end)
	}
	if closed(fl.ended) {
		return call.End(fl.end)
	}
	s.logger.Debug("The container's log is gone before a read showed its end; its live output stops",
		"attempt", fl.attempt, "container", fl.container)
	return errGiveUp
}

// open opens fl's container's log and reads past its first at bytes, which
// were sent already. It follows the log until a read showed the container
// ended, and reads it without a follow from then on, which Kubernetes can
// serve when it can follow no log. The log of an ended container that holds
// fewer than at bytes, or, when at is where the follower stands, does not
// read the same up to there, is errNothingToAdd: a read that ended early looks
// the same, so the log is opened once more, at once, before that is believed.
// An error leaves pos where it stood, with no log open.
func (s *Service) open(ctx context.Context, fl *follower, pos *position, at uint64) error {
	err := s.openOnce(ctx, fl, pos, at)
	if errors.Is(err, errNothingToAdd) {
		err = s.openOnce(ctx, fl, pos, at)
	}
	return err
}

// openOnce is one try of open.
func (s *Service) openOnce(ctx context.Context, fl *follower, pos *position, at uint64) error {
	open, follows := s.logs.FollowLog, true
	if closed(fl.ended) {
		open, follows = s.logs.ReadPodLog, false
	}
	log, err := open(ctx, fl.pod, fl.container)
	if err != nil {
		return err
	}
	opened := position{log: log, follows: follows}
	if !follows && at == pos.read {
		// The follower read these bytes itself, so it can tell a rotated log.
		var stands logtail.Standing
		stands, err = pos.tail.Stands(log, int64(at)) //nolint:gosec // G115: a position in a log file, which an int64 holds
		if err == nil && stands != logtail.GoesOn {
			err = errNothingToAdd
		}
		opened.read, opened.tail = at, pos.tail
	} else if err = skip(&opened, at); !follows && errors.Is(err, io.EOF) {
		err = errNothingToAdd
	}
	if err != nil {
		_ = log.Close()
		return err
	}
	pos.log, pos.follows, pos.from, pos.read, pos.tail = opened.log, opened.follows, at, opened.read, opened.tail
	return nil
}

// skip reads pos's log up to the position at, dropping what it reads.
func skip(pos *position, at uint64) error {
	buf := make([]byte, workerprotocol.OutputChunkBytes)
	for pos.read < at {
		chunk := buf
		if left := at - pos.read; left < uint64(len(chunk)) {
			chunk = chunk[:left]
		}
		n, err := pos.log.Read(chunk)
		if n > 0 {
			pos.read += uint64(n)
			_, _ = pos.tail.Write(chunk[:n])
		}
		if err != nil && pos.read < at {
			// A reader may return its last bytes with io.EOF: only a
			// skip that stopped short of at failed.
			return fmt.Errorf("read past the output sent already: %w", err)
		}
	}
	return nil
}
