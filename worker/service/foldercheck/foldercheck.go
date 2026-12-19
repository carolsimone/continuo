// Package foldercheck is the check of the worker's file folder (file_folder):
// it measures the folder at a fixed interval against its limit, shows each
// measure it judges on the worker's gauges, and fails while the folder is full
// (filefolder.Full), so the worker takes no new Run before Kubernetes evicts
// it for a folder that outgrew its limit. The Jobs already running go on.
// While the folder is full it first gives back the copies of inputs the
// worker keeps (WithKeptCopies), which nothing else drops while the worker
// takes no new Run.
package foldercheck

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/worker/domain/checks"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config holds the check's settings.
type Config struct {
	// Limit is the folder's limit in bytes, above zero
	// (WORKER_FILE_DIR_SIZE_LIMIT).
	Limit int64
	// Every is how often the folder is measured. Default 15 seconds.
	Every time.Duration
}

// DefaultEvery is how often the worker measures its file folder.
const DefaultEvery = 15 * time.Second

// state is what the last measure found.
type state int

const (
	notMeasured state = iota
	hasRoom
	full
	unmeasurable
)

// Service is the file folder check (ports.Check).
type Service struct {
	cfg    Config
	folder ports.FileFolder
	gauges ports.FolderGauges
	logger *slog.Logger
	// copies are the copies of inputs the worker keeps, which the check gives
	// back while the folder is full; nil gives back none.
	copies ports.KeptCopies

	mu     sync.Mutex
	result checks.Result
	state  state
	// full is whether the last measure that worked found the folder full,
	// which a measure that fails leaves as it was.
	full bool

	// changed receives a value after the result changes or a measure a
	// person asked for ended; again holds a person's ask to measure now.
	changed chan struct{}
	again   chan struct{}
}

var _ ports.Check = (*Service)(nil)

// Option changes how New builds a Service.
type Option func(*Service)

// WithKeptCopies gives back copies, the copies of inputs the worker keeps in
// the folder, while a measure finds the folder full: the cache drops a copy
// only to write a new one, which a worker that takes no new Run never does,
// so without this its copies could hold the folder full for good.
func WithKeptCopies(copies ports.KeptCopies) Option { return func(s *Service) { s.copies = copies } }

// New returns the check of the folder, which shows each measure it judges on
// gauges (nil shows none). Until its first measure the check fails, not
// checked yet: a worker that has not measured its folder cannot tell whether
// it has room.
func New(cfg Config, folder ports.FileFolder, gauges ports.FolderGauges, logger *slog.Logger, opts ...Option) *Service {
	if cfg.Every <= 0 {
		cfg.Every = DefaultEvery
	}
	s := &Service{cfg: cfg, folder: folder, gauges: gauges, logger: logger,
		result:  checks.Fail(model.WorkerCheckFileFolder, checks.NotCheckedYet, time.Time{}),
		changed: make(chan struct{}, 1), again: make(chan struct{}, 1)}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Result implements ports.Check: the check file_folder, failed while the
// folder is full or cannot be measured, with the time of the last measure.
func (s *Service) Result() checks.Result {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.result
}

// Problem is why the check fails, nil while it passes; /ready lists it.
func (s *Service) Problem() error {
	r := s.Result()
	if r.Failed() {
		return errors.New(r.Problem)
	}
	return nil
}

// Changed implements ports.Check.
func (s *Service) Changed() <-chan struct{} { return s.changed }

// RunAgain implements ports.Check: Run measures the folder again at once.
func (s *Service) RunAgain() {
	select {
	case s.again <- struct{}{}:
	default:
	}
}

// Run measures the folder at once, then every Config.Every and whenever a
// person asks, until ctx ends.
func (s *Service) Run(ctx context.Context) {
	s.measure(ctx, false)
	tick := time.NewTicker(s.cfg.Every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			s.measure(ctx, false)
		case <-s.again:
			s.measure(ctx, true)
		}
	}
}

// measure measures the folder and keeps the check's result, signalling a
// change when the result changed (it passed or failed, or its problem reads
// otherwise: the sizes, share and largest part of a full folder are rounded,
// so a folder that stays full signals only as they move), or, asked being
// true, whatever it found.
func (s *Service) measure(ctx context.Context, asked bool) {
	bytes, err := s.measureMakingRoom(ctx)
	if ctx.Err() != nil {
		return
	}
	now := time.Now()
	var u filefolder.Use
	if err == nil {
		u = filefolder.Use{Bytes: bytes, Limit: s.cfg.Limit}
		if s.gauges != nil {
			s.gauges.FileFolder(u)
		}
	}

	s.mu.Lock()
	stateBefore, resultBefore := s.state, s.result
	switch {
	case err != nil:
		s.state = unmeasurable
		s.result = checks.Fail(model.WorkerCheckFileFolder, "the file folder cannot be measured: "+err.Error(), now)
	case filefolder.Full(u, s.full):
		s.full, s.state = true, full
		s.result = checks.Fail(model.WorkerCheckFileFolder, filefolder.Problem(u), now)
	default:
		s.full, s.state = false, hasRoom
		s.result = checks.Pass(model.WorkerCheckFileFolder, now)
	}
	stateAfter, resultAfter := s.state, s.result
	s.mu.Unlock()

	if stateAfter != stateBefore {
		s.log(stateBefore, stateAfter, resultAfter.Problem, u)
	}
	if asked || resultAfter.Passed != resultBefore.Passed || resultAfter.Problem != resultBefore.Problem {
		select {
		case s.changed <- struct{}{}:
		default:
		}
	}
}

// measureMakingRoom measures the folder, and while the measure finds it full
// gives back the copies of inputs the worker keeps, the ones used longest ago
// first, as many as the folder must free to hold less than RoomPercent, and
// measures it again, until it has room or no copy is left to give back; the
// check judges the last measure, so giving back copies never shows the
// folder full for a moment. Only the measure loop calls it, so it reads
// s.full without the lock.
func (s *Service) measureMakingRoom(ctx context.Context) (map[string]int64, error) {
	bytes, err := s.folder.Measure(ctx)
	for err == nil && s.copies != nil {
		u := filefolder.Use{Bytes: bytes, Limit: s.cfg.Limit}
		if !filefolder.Full(u, s.full) {
			break
		}
		freed := s.copies.GiveBack(u.AboveRoom())
		if freed == 0 {
			break
		}
		s.logger.Info("The worker's file folder is nearly full; the worker gave back copies of inputs it keeps, which it fetches again when a Job reads them",
			"check", string(model.WorkerCheckFileFolder), "freed_bytes", freed, "bytes", u.Total(), "limit_bytes", u.Limit)
		bytes, err = s.folder.Measure(ctx)
	}
	return bytes, err
}

// log tells what a change of the check's state means for the worker.
func (s *Service) log(before, after state, problem string, u filefolder.Use) {
	check := string(model.WorkerCheckFileFolder)
	switch after {
	case full:
		s.logger.Warn("The worker's file folder is nearly full; the worker takes no new Run until it has room again, and the running Jobs go on",
			"check", check, "problem", problem, "bytes", u.Total(), "limit_bytes", u.Limit)
	case unmeasurable:
		s.logger.Error("The worker's file folder cannot be measured; the worker takes no new Run until it can", "check", check, "problem", problem)
	case hasRoom:
		if before != notMeasured {
			s.logger.Info("The worker's file folder has room again; the worker takes new Runs", "check", check, "bytes", u.Total(), "limit_bytes", u.Limit)
		}
	}
}
