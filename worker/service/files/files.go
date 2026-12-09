// Package files serves the files the worker's Jobs read and write: the
// stage-in step of a Job reads each input through the worker, and the
// stage-out step hands each output to it, both through a link the worker made
// for that Job, that file and that direction (domain/filelink). Only a pod of
// the link's Job may use it. The worker asks execution-controller for an
// input (Fetch) and keeps one copy of an input that never changes, under its
// recipe's cache key, so the pods of one release cause one download; it holds
// an output on its disk until it hands it to execution-controller (Deliver)
// once the attempt ended. Each worker caps how many transfers to and from
// execution-controller run at once.
package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/workerprotocol"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config holds the service's limits; a zero field selects its default.
type Config struct {
	// Streams is how many transfers to and from execution-controller run at
	// once (WORKER_FILE_STREAMS). Default 8.
	Streams int
	// PodWait is how long a request waits for Kubernetes to show the address
	// of the pod it came from before its link is refused: a pod's first
	// container can start a moment before the API shows the pod's address.
	// Default 5 seconds.
	PodWait time.Duration
}

// Service serves the Jobs' files; see the package documentation.
type Service struct {
	// stop ends the downloads the requests for one cache key share, which
	// no single request's end ends: the worker's own context.
	stop    context.Context
	cfg     Config
	links   filelink.Signer
	pods    ports.PodAddresses
	files   ports.Files
	cache   ports.FileCache
	spool   ports.OutputSpool
	logger  *slog.Logger
	now     func() time.Time
	streams chan struct{}

	mu      sync.Mutex
	flights map[string]*flight
	// tooLarge are the cache keys whose file was larger than the cache's
	// limit, with when that was found: for tooLargeKeep their requests fetch
	// the file with no try at keeping it.
	tooLarge map[string]time.Time
}

// flight is one revalidation of a cached input that the requests for the
// same cache key share.
type flight struct {
	done chan struct{}
	err  error
}

// tooLargeKeep is how long a cache key whose file was larger than the
// cache's limit is served without a try at keeping it: a key that names an
// image by tag can come to name a smaller file.
const tooLargeKeep = time.Hour

// New returns the Service. files is execution-controller, through the open
// connection; the downloads the requests for one cache key share end with
// stop.
func New(stop context.Context, cfg Config, links filelink.Signer, pods ports.PodAddresses, files ports.Files, cache ports.FileCache,
	spool ports.OutputSpool, logger *slog.Logger) *Service {
	if cfg.Streams <= 0 {
		cfg.Streams = 8
	}
	if cfg.PodWait <= 0 {
		cfg.PodWait = 5 * time.Second
	}
	return &Service{stop: stop, cfg: cfg, links: links, pods: pods, files: files, cache: cache, spool: spool, logger: logger, now: time.Now,
		streams: make(chan struct{}, cfg.Streams), flights: map[string]*flight{}, tooLarge: map[string]time.Time{}}
}

var (
	_ ports.Outputs  = (*Service)(nil)
	_ ports.JobFiles = (*Service)(nil)
	_ ports.Logs     = (*Service)(nil)
)

// DeliverLog hands execution-controller the log of attempt in one of the
// transfers that may run at once (ports.Logs).
func (s *Service) DeliverLog(ctx context.Context, att, log string) (string, string, error) {
	release, err := s.slot(ctx)
	if err != nil {
		return "", "", err
	}
	defer release()
	return s.files.DeliverLog(ctx, att, log)
}

// PruneOutputs releases every output held for an attempt whose Job jobs no
// longer lists, which no exit record will hand on.
func (s *Service) PruneOutputs(ctx context.Context, jobs ports.JobLister) error {
	listed, err := jobs.List(ctx)
	if err != nil {
		return err
	}
	keep := map[string]bool{}
	for _, j := range listed {
		keep[j.Attempt] = true
	}
	held, err := s.spool.Attempts()
	if err != nil {
		return err
	}
	var errs []error
	for _, att := range held {
		if !keep[att] {
			errs = append(errs, s.spool.Release(att))
		}
	}
	return errors.Join(errs...)
}

// podAddressPoll is how often a request reads the pods while it waits for
// the address of the pod it came from (Config.PodWait).
const podAddressPoll = 250 * time.Millisecond

// check returns the link of token when the pod at peer, an IP address, may
// use it in direction out: the link is this worker's, unchanged, not
// expired, of that direction, and peer is a pod of its Job, waited for up to
// Config.PodWait.
func (s *Service) check(ctx context.Context, token, peer string, out bool) (filelink.Link, error) {
	l, err := s.links.Check(token, s.now())
	if err != nil {
		return filelink.Link{}, err
	}
	if l.Out != out {
		return filelink.Link{}, fmt.Errorf("%w: it is a link for the other direction", filelink.ErrRefused)
	}
	ip := net.ParseIP(peer)
	if ip == nil {
		return filelink.Link{}, fmt.Errorf("%w: %q is no address", filelink.ErrRefused, peer)
	}
	deadline := s.now().Add(s.cfg.PodWait)
	for {
		addrs, err := s.pods.PodAddresses(ctx, l.Job)
		if err != nil {
			return filelink.Link{}, fmt.Errorf("%w: the pods of Job %s cannot be read: %v", ports.ErrFileUnavailable, l.Job, err)
		}
		if slices.ContainsFunc(addrs, func(a string) bool { return ip.Equal(net.ParseIP(a)) }) {
			return l, nil
		}
		if !s.now().Before(deadline) {
			return filelink.Link{}, fmt.Errorf("%w: only a pod of Job %s may use its links, and %s is none", filelink.ErrRefused, l.Job, peer)
		}
		select {
		case <-time.After(podAddressPoll):
		case <-ctx.Done():
			return filelink.Link{}, fmt.Errorf("%w: waiting for the pods of Job %s: %v", ports.ErrFileUnavailable, l.Job, ctx.Err())
		}
	}
}

// slot takes one of the transfers that may run at once, waiting while all
// are taken; the caller gives it back.
func (s *Service) slot(ctx context.Context) (func(), error) {
	select {
	case s.streams <- struct{}{}:
		return func() { <-s.streams }, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: waiting for a free transfer: %v", ports.ErrFileUnavailable, ctx.Err())
	}
}

// OpenInput returns the input file the link token names, for the pod at
// peer, and its size. An input with a cache key is served from the copy the
// worker keeps, once execution-controller confirmed it is still the stored
// version; requests for the same key share that one check. A file larger
// than the cache's limit is fetched for each request, and its key is
// remembered so no later request tries to keep it; one the copies being
// written leave no room for is served without a copy. The caller
// closes the body. Errors: as ports.JobFiles names them.
func (s *Service) OpenInput(ctx context.Context, token, peer string) (io.ReadCloser, error) {
	l, err := s.check(ctx, token, peer, false)
	if err != nil {
		return nil, err
	}
	if l.CacheKey != "" && !s.knownTooLarge(l.CacheKey) {
		body, err := s.cached(ctx, l)
		switch {
		case errors.Is(err, ports.ErrTooLargeToKeep):
			s.mu.Lock()
			s.tooLarge[l.CacheKey] = s.now()
			s.mu.Unlock()
		case errors.Is(err, ports.ErrNoRoomNow):
		default:
			return body, err
		}
	}
	return s.fetch(ctx, l)
}

// knownTooLarge reports whether the file of key was found larger than the
// cache's limit within tooLargeKeep.
func (s *Service) knownTooLarge(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.tooLarge[key]
	if ok && s.now().Sub(at) >= tooLargeKeep {
		delete(s.tooLarge, key)
		return false
	}
	return ok
}

// fetch asks execution-controller for the link's input, holding a transfer
// until the body is closed.
func (s *Service) fetch(ctx context.Context, l filelink.Link) (io.ReadCloser, error) {
	release, err := s.slot(ctx)
	if err != nil {
		return nil, err
	}
	f, err := s.files.Fetch(ctx, l.Attempt, l.File, "")
	if err != nil {
		release()
		return nil, fmt.Errorf("%w: fetch %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	switch {
	case f.Refused != "":
		release()
		return nil, fmt.Errorf("%w: execution-controller refused %s of attempt %s: %s", filelink.ErrRefused, l.File, l.Attempt, f.Refused)
	case f.Absent:
		release()
		return nil, fmt.Errorf("%w: %s of attempt %s", ports.ErrFileAbsent, l.File, l.Attempt)
	case f.Unchanged:
		release()
		return nil, fmt.Errorf("%w: execution-controller answered %s of attempt %s unchanged, though the worker keeps no copy",
			ports.ErrFileUnavailable, l.File, l.Attempt)
	}
	return &heldBody{ReadCloser: f.Body, release: release}, nil
}

// heldBody gives its transfer back once it is closed.
type heldBody struct {
	io.ReadCloser
	once    sync.Once
	release func()
}

func (b *heldBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.release)
	return err
}

// cached serves the link's input from the copy kept under its cache key,
// after the flight that checks the copy against the stored file.
func (s *Service) cached(ctx context.Context, l filelink.Link) (io.ReadCloser, error) {
	if err := s.revalidate(ctx, l); err != nil {
		return nil, err
	}
	body, _, ok, err := s.cache.Open(l.CacheKey)
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: read the kept copy of %s: %v", ports.ErrFileUnavailable, l.File, err)
	case !ok:
		return nil, fmt.Errorf("%w: the kept copy of %s went before it could be read", ports.ErrFileUnavailable, l.File)
	}
	return body, nil
}

// revalidate brings the copy kept under the link's cache key up to the
// stored version, joining the flight already under way for the key, if any.
func (s *Service) revalidate(ctx context.Context, l filelink.Link) error {
	s.mu.Lock()
	f, joined := s.flights[l.CacheKey]
	if !joined {
		f = &flight{done: make(chan struct{})}
		s.flights[l.CacheKey] = f
	}
	s.mu.Unlock()
	if !joined {
		// The flight serves every pod that waits for the key, so the first
		// pod's request ending does not end it; the link's time and the
		// worker's own end bound it.
		flightCtx, cancel := context.WithDeadline(s.stop, l.Expires)
		f.err = s.refresh(flightCtx, l)
		cancel()
		s.mu.Lock()
		delete(s.flights, l.CacheKey)
		s.mu.Unlock()
		close(f.done)
	}
	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return fmt.Errorf("%w: waiting for %s: %v", ports.ErrFileUnavailable, l.File, ctx.Err())
	}
}

// refresh asks execution-controller whether the kept copy of the link's
// input is the stored version, and keeps the stored file when it is not. A
// file no longer stored drops the copy.
func (s *Service) refresh(ctx context.Context, l filelink.Link) error {
	have := ""
	if body, version, ok, err := s.cache.Open(l.CacheKey); err == nil && ok {
		have = version
		_ = body.Close()
	}
	release, err := s.slot(ctx)
	if err != nil {
		return err
	}
	defer release()
	f, err := s.files.Fetch(ctx, l.Attempt, l.File, have)
	if err != nil {
		return fmt.Errorf("%w: fetch %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	switch {
	case f.Refused != "":
		return fmt.Errorf("%w: execution-controller refused %s of attempt %s: %s", filelink.ErrRefused, l.File, l.Attempt, f.Refused)
	case f.Absent:
		if err := s.cache.Drop(l.CacheKey); err != nil {
			s.logger.Warn("Dropping the kept copy of a file no longer stored failed", "cache_key", l.CacheKey, "error", err)
		}
		return fmt.Errorf("%w: %s of attempt %s", ports.ErrFileAbsent, l.File, l.Attempt)
	case f.Unchanged:
		return nil
	}
	defer func() { _ = f.Body.Close() }()
	if err := s.cache.Keep(l.CacheKey, f.Version, int64(min(f.Size, uint64(math.MaxInt64))), f.Body); err != nil { //nolint:gosec // G115: min keeps it within int64.
		if errors.Is(err, ports.ErrTooLargeToKeep) || errors.Is(err, ports.ErrNoRoomNow) {
			return err
		}
		return fmt.Errorf("%w: keep %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	s.logger.Info("Kept a copy of a file that never changes", "cache_key", l.CacheKey, "version", f.Version, "bytes", f.Size)
	return nil
}

// ReceiveOutput holds body as the output file the link token names, for the
// pod at peer, until the attempt ended and the worker hands it to
// execution-controller. Errors: filelink.ErrRefused and ErrExpired for a
// link the pod may not use, ports.ErrTooLarge for a body over
// workerprotocol.MaxOutputBytes, and ports.ErrFileUnavailable.
func (s *Service) ReceiveOutput(ctx context.Context, token, peer string, body io.Reader) error {
	l, err := s.check(ctx, token, peer, true)
	if err != nil {
		return err
	}
	if err := s.spool.Hold(l.Attempt, l.File, body, workerprotocol.MaxOutputBytes); err != nil {
		if errors.Is(err, ports.ErrTooLarge) {
			return err
		}
		return fmt.Errorf("%w: hold %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	return nil
}

// Release removes the outputs held for the attempt, once its exit record is
// sealed.
func (s *Service) Release(att string) error { return s.spool.Release(att) }

// Store hands execution-controller every output of the attempt that the
// stage-out step staged out, each tried again with a growing wait until it is
// stored, refused, or ctx ends, and returns what became of each output, in
// the order of outputs: stored with its location, or missing with why; an
// optional output the containers did not write is left out. It keeps what
// it holds of the attempt until Release.
func (s *Service) Store(ctx context.Context, att string, outputs []recipe.File, printed []attempt.FileEnd) []attempt.FileEnd {
	said := map[string]attempt.FileEnd{}
	for _, f := range printed {
		said[f.File] = f
	}
	ends := make([]attempt.FileEnd, 0, len(outputs))
	for _, out := range outputs {
		if end, ok := s.storeOne(ctx, att, out, said[out.ID]); ok {
			ends = append(ends, end)
		}
	}
	return ends
}

// storeOne hands over one output; said is what the stage-out step said of
// it. ok is false for an optional output the containers did not write,
// which is not missing.
func (s *Service) storeOne(ctx context.Context, att string, out recipe.File, said attempt.FileEnd) (end attempt.FileEnd, ok bool) {
	end = attempt.FileEnd{File: out.ID, Output: true, State: pkgmodel.WorkerFileStateMissing}
	body, held, err := s.spool.Open(att, out.ID)
	if held {
		_ = body.Close()
	}
	if err != nil || !held {
		switch {
		case err != nil:
			end.Detail = "the worker could not read what the stage-out step handed it: " + err.Error()
		case out.Optional && said.State == pkgmodel.WorkerFileStateAbsent:
			return attempt.FileEnd{}, false
		case said.Detail != "":
			end.Detail = said.Detail
		default:
			end.Detail = "the stage-out step did not hand it to the worker"
		}
		return end, true
	}
	wait := time.Second
	for {
		location, refused, err := s.deliver(ctx, att, out.ID)
		switch {
		case err == nil && refused == "":
			end.State, end.Location = pkgmodel.WorkerFileStateStored, location
			return end, true
		case refused != "":
			end.Detail = "execution-controller refused it: " + refused
			return end, true
		}
		s.logger.Warn("Handing an output to execution-controller failed; trying again", "attempt", att, "file", out.ID, "error", err)
		select {
		case <-time.After(wait):
			wait = min(wait*2, 15*time.Second)
		case <-ctx.Done():
			end.Detail = "it could not be stored in time: " + err.Error()
			return end, true
		}
	}
}

// deliver hands over the held output once, in one transfer.
func (s *Service) deliver(ctx context.Context, att, file string) (string, string, error) {
	release, err := s.slot(ctx)
	if err != nil {
		return "", "", err
	}
	defer release()
	body, held, err := s.spool.Open(att, file)
	if err != nil || !held {
		return "", "", fmt.Errorf("read the held output %s: %v", file, err)
	}
	defer func() { _ = body.Close() }()
	return s.files.DeliverOutput(ctx, att, file, body)
}
