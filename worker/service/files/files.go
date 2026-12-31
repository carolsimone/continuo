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
//
// The service also keeps the worker's stamps (domain/stamp): it stamps each
// output it hands to execution-controller under the name the recipe gives it,
// an archive member by member, hands over one the recipe names no stamp name
// for with no stamp, and serves an input whose link names a stamp
// only once the whole input matched the stamp execution-controller keeps
// beside it, before the pod reads a byte of it.
package files

import (
	"archive/tar"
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
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Config holds the service's limits; a zero field selects its default.
type Config struct {
	// Streams is how many transfers to and from execution-controller run at
	// once (WORKER_FILE_STREAMS). Default 8.
	Streams int
	// PodWait is how long a request waits for Kubernetes to show the address
	// of the pod it came from before its link is refused: a pod's first
	// container starts before the API shows the pod's address, by a moment, or
	// by many seconds when many Jobs start at once on one machine. Default 30
	// seconds.
	PodWait time.Duration
	// InputLimit is the largest input the worker buffers to check its stamp
	// before it serves it; a larger one is refused (ports.ErrTooLarge).
	// Default MaxInputBytes.
	InputLimit int64
}

// Service serves the Jobs' files; see the package documentation.
type Service struct {
	// stop ends the downloads the requests for one cache key share, which
	// no single request's end ends: the worker's own context.
	stop     context.Context
	cfg      Config
	links    filelink.Signer
	pods     ports.PodAddresses
	files    ports.Files
	cache    ports.FileCache
	spool    ports.OutputSpool
	buffers  ports.Buffers
	stamps   *stamp.Keyring
	refusals ports.Refusals
	logger   *slog.Logger
	now      func() time.Time
	streams  chan struct{}

	mu      sync.Mutex
	flights map[string]*flight
	// tooLarge are the cache keys whose file was larger than the cache's
	// limit, with when that was found: for tooLargeKeep their requests fetch
	// the file with no try at keeping it.
	tooLarge map[string]time.Time
	// matched is, by cache key, the kept copy whose stamp last matched, so
	// the pods that read one copy do not each read it whole again to check
	// it.
	matched map[string]matchedCopy
}

// flight is one revalidation of a cached input that the requests for the
// same cache key share. Once it is done, version is the version of the copy
// it left kept and stamp the stamp execution-controller keeps beside that
// version.
type flight struct {
	done    chan struct{}
	err     error
	version string
	stamp   string
}

// matchedCopy is a kept copy whose stamp matched: its version, the stamp it
// matched, the stamp name it matched under and the stamper that checked it.
type matchedCopy struct {
	version string
	stamp   string
	name    recipe.StampName
	stamper stamp.Stamper
}

// same reports whether c and o are the same copy, stamp, stamp name and key.
func (c matchedCopy) same(o matchedCopy) bool {
	return c.version == o.version && c.stamp == o.stamp && c.name == o.name && c.stamper.Equal(o.stamper)
}

// MaxInputBytes bounds an input the worker buffers to check its stamp before
// it serves it.
const MaxInputBytes = workerprotocol.MaxOutputBytes

// Option changes how New builds a Service.
type Option func(*Service)

// WithRefusals counts on r every input the service refuses for its stamp.
func WithRefusals(r ports.Refusals) Option { return func(s *Service) { s.refusals = r } }

// tooLargeKeep is how long a cache key whose file was larger than the
// cache's limit is served without a try at keeping it: a key that names an
// image by tag can come to name a smaller file.
const tooLargeKeep = time.Hour

// New returns the Service. files is execution-controller, through the open
// connection; the downloads the requests for one cache key share end with
// stop. stamps holds the stamper the service stamps outputs and checks inputs
// with, which the connector sets.
func New(stop context.Context, cfg Config, links filelink.Signer, pods ports.PodAddresses, files ports.Files, cache ports.FileCache,
	spool ports.OutputSpool, buffers ports.Buffers, stamps *stamp.Keyring, logger *slog.Logger, opts ...Option) *Service {
	if cfg.Streams <= 0 {
		cfg.Streams = 8
	}
	if cfg.PodWait <= 0 {
		cfg.PodWait = 30 * time.Second
	}
	if cfg.InputLimit <= 0 {
		cfg.InputLimit = MaxInputBytes
	}
	s := &Service{stop: stop, cfg: cfg, links: links, pods: pods, files: files, cache: cache, spool: spool, buffers: buffers,
		stamps: stamps, refusals: noRefusals{}, logger: logger, now: time.Now, streams: make(chan struct{}, cfg.Streams),
		flights: map[string]*flight{}, tooLarge: map[string]time.Time{}, matched: map[string]matchedCopy{}}
	for _, o := range opts {
		o(s)
	}
	return s
}

// noRefusals counts nothing.
type noRefusals struct{}

func (noRefusals) Refused(pkgmodel.WorkerRefusal) {}

var (
	_ ports.Outputs  = (*Service)(nil)
	_ ports.JobFiles = (*Service)(nil)
	_ ports.Logs     = (*Service)(nil)
)

// DeliverLog hands execution-controller the failed-log copy of attempt in one
// of the transfers that may run at once (ports.Logs).
func (s *Service) DeliverLog(ctx context.Context, att string, log io.Reader) (string, string, error) {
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

// OpenInput returns the input file the link token names, for the pod at peer,
// and its size. An input with a cache key is served from the copy the worker
// keeps, once execution-controller confirmed it is still the stored version;
// requests for the same key share that one check. A file larger than the
// cache's limit is fetched for each request, and its key is remembered so no
// later request tries to keep it; one the copies being written leave no room
// for is served without a copy. An input whose link names a stamp is served
// only once the whole file matched the stamp execution-controller keeps
// beside it (a kept copy is checked again only when its version, its stamp or
// the worker's key changed; any other input is buffered in the worker's file
// folder to be checked), so the pod never reads a byte of a file that does
// not match: ports.ErrStampMismatch, counted as a stamp_mismatch refusal. The
// caller closes the body. Errors: as ports.JobFiles names them.
func (s *Service) OpenInput(ctx context.Context, token, peer string) (io.ReadCloser, error) {
	l, err := s.check(ctx, token, peer, false)
	if err != nil {
		return nil, err
	}
	if l.Stamped {
		if _, err := s.checker(l); err != nil {
			return nil, err
		}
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
// until the body is closed; an input whose link names a stamp is buffered
// and checked first (checkedFetch).
func (s *Service) fetch(ctx context.Context, l filelink.Link) (io.ReadCloser, error) {
	if l.Stamped {
		return s.checkedFetch(ctx, l)
	}
	f, release, err := s.fetchOnce(ctx, l)
	if err != nil {
		return nil, err
	}
	return &heldBody{ReadCloser: f.Body, release: release}, nil
}

// checkedFetch fetches the link's input into a buffer, giving its transfer
// back once it is whole, and returns the buffer once the file matched the
// stamp execution-controller sent with it; an input over Config.InputLimit,
// or over all the bytes the buffers may hold, is ports.ErrTooLarge, which
// trying again does not change, and one the inputs buffered now leave no
// room for is ports.ErrFileUnavailable, a transfer to try again.
func (s *Service) checkedFetch(ctx context.Context, l filelink.Link) (io.ReadCloser, error) {
	stamper, err := s.checker(l)
	if err != nil {
		return nil, err
	}
	f, release, err := s.fetchOnce(ctx, l)
	if err != nil {
		return nil, err
	}
	// size is the input's size as its answer says, held to one byte over the
	// limit, so an input over the limit is too large whatever its answer says.
	size := s.cfg.InputLimit + 1
	if f.Size < uint64(size) { //nolint:gosec // InputLimit is positive, so size converts exactly
		size = int64(f.Size) //nolint:gosec // f.Size is below size, an int64
	}
	buf, err := s.buffers.Buffer(f.Body, size, s.cfg.InputLimit)
	_ = f.Body.Close()
	release()
	switch {
	case errors.Is(err, ports.ErrTooLarge):
		return nil, fmt.Errorf("input %s of attempt %s cannot be checked against its stamp: %w", l.File, l.Attempt, err)
	case errors.Is(err, ports.ErrNoBufferRoomNow):
		return nil, fmt.Errorf("%w: input %s of attempt %s: %w", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	case err != nil:
		return nil, fmt.Errorf("%w: buffer %s of attempt %s to check its stamp: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	if err := s.match(l, stamper, buf, f.Stamp); err != nil {
		_ = buf.Close()
		return nil, err
	}
	return buf, nil
}

// fetchOnce asks execution-controller for the link's input and returns its
// answer, whose body holds a transfer until release gives it back.
func (s *Service) fetchOnce(ctx context.Context, l filelink.Link) (ports.Fetched, func(), error) {
	release, err := s.slot(ctx)
	if err != nil {
		return ports.Fetched{}, nil, err
	}
	f, err := s.files.Fetch(ctx, l.Attempt, l.File, "")
	if err != nil {
		release()
		return ports.Fetched{}, nil, fmt.Errorf("%w: fetch %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	switch {
	case f.Refused != "":
		release()
		return ports.Fetched{}, nil, fmt.Errorf("%w: execution-controller refused %s of attempt %s: %s", filelink.ErrRefused, l.File, l.Attempt, f.Refused)
	case f.Absent:
		release()
		return ports.Fetched{}, nil, fmt.Errorf("%w: %s of attempt %s", ports.ErrFileAbsent, l.File, l.Attempt)
	case f.Unchanged:
		release()
		return ports.Fetched{}, nil, fmt.Errorf("%w: execution-controller answered %s of attempt %s unchanged, though the worker keeps no copy",
			ports.ErrFileUnavailable, l.File, l.Attempt)
	}
	return f, release, nil
}

// checker is the stamper the link's input is checked with: the current one,
// or ports.ErrFileUnavailable while the worker holds no stamp key it can use:
// none yet, or a certificate that names no tenant.
func (s *Service) checker(l filelink.Link) (stamp.Stamper, error) {
	stamper, ok := s.stamps.Stamper()
	if !ok {
		return stamp.Stamper{}, fmt.Errorf("%w: the worker holds no stamp key it can use, so it cannot check %s of attempt %s",
			ports.ErrFileUnavailable, l.File, l.Attempt)
	}
	return stamper, nil
}

// match checks with stamper that body, read from its start, matches the kept
// stamp under the link's stamp name, and leaves body at its start; a body
// that does not is ErrStampMismatch, counted and logged.
func (s *Service) match(l filelink.Link, stamper stamp.Stamper, body io.ReadSeeker, kept string) error {
	matches, err := stamper.Matches(l.StampName, kept, body)
	if err == nil {
		_, err = body.Seek(0, io.SeekStart)
	}
	if err != nil {
		return fmt.Errorf("%w: read %s of attempt %s to check its stamp: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	if !matches {
		return s.mismatch(l, kept)
	}
	return nil
}

// mismatch is the refusal of the link's input, which does not match the kept
// stamp: counted as a stamp_mismatch refusal and logged.
func (s *Service) mismatch(l filelink.Link, kept string) error {
	s.refusals.Refused(pkgmodel.WorkerRefusalStampMismatch)
	why := "it does not match the stamp kept beside it"
	if kept == "" {
		why = "no stamp is kept beside it"
	}
	s.logger.Warn("Refused an input that does not match its stamp", "attempt", l.Attempt, "file", l.File, "job_name", l.Job,
		"stamp_release", l.StampName.Release, "stamp_path", l.StampName.Path, "reason", why)
	return fmt.Errorf("%w: the input %s must match the stamp of %s, and %s", ports.ErrStampMismatch, l.File, l.StampName, why)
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
// after the flight that checks the copy against the stored file; an input
// whose link names a stamp, once the copy matched it (keptMatches).
func (s *Service) cached(ctx context.Context, l filelink.Link) (io.ReadCloser, error) {
	kept, err := s.revalidate(ctx, l)
	if err != nil {
		return nil, err
	}
	body, version, ok, err := s.cache.Open(l.CacheKey)
	switch {
	case err != nil:
		return nil, fmt.Errorf("%w: read the kept copy of %s: %v", ports.ErrFileUnavailable, l.File, err)
	case !ok:
		return nil, fmt.Errorf("%w: the kept copy of %s went before it could be read", ports.ErrFileUnavailable, l.File)
	}
	if !l.Stamped {
		return body, nil
	}
	if version != kept.version {
		_ = body.Close()
		return nil, fmt.Errorf("%w: the kept copy of %s changed while it was checked", ports.ErrFileUnavailable, l.File)
	}
	if err := s.keptMatches(l, body, kept); err != nil {
		_ = body.Close()
		return nil, err
	}
	return body, nil
}

// keptMatches checks the kept copy body of the link's input, at the version
// and with the stamp the flight left, against the link's stamp name: a copy
// that matched before, at the same version and stamp, under the same name and
// with the same key, is not read again.
func (s *Service) keptMatches(l filelink.Link, body io.ReadSeeker, kept *flight) error {
	stamper, err := s.checker(l)
	if err != nil {
		return err
	}
	now := matchedCopy{version: kept.version, stamp: kept.stamp, name: l.StampName, stamper: stamper}
	s.mu.Lock()
	before, seen := s.matched[l.CacheKey]
	s.mu.Unlock()
	if seen && before.same(now) {
		return nil
	}
	if err := s.match(l, stamper, body, kept.stamp); err != nil {
		return err
	}
	s.mu.Lock()
	if _, known := s.matched[l.CacheKey]; !known && len(s.matched) >= maxMatched {
		// The copies come and go with the cache: forgetting what matched only
		// makes the next request of each copy read it again.
		clear(s.matched)
	}
	s.matched[l.CacheKey] = now
	s.mu.Unlock()
	return nil
}

// maxMatched bounds how many kept copies the service remembers matched.
const maxMatched = 1024

// revalidate brings the copy kept under the link's cache key up to the
// stored version, joining the flight already under way for the key, if any,
// and returns the flight, which names the version it left kept and its stamp.
func (s *Service) revalidate(ctx context.Context, l filelink.Link) (*flight, error) {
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
		f.version, f.stamp, f.err = s.refresh(flightCtx, l)
		cancel()
		s.mu.Lock()
		delete(s.flights, l.CacheKey)
		s.mu.Unlock()
		close(f.done)
	}
	select {
	case <-f.done:
		return f, f.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%w: waiting for %s: %v", ports.ErrFileUnavailable, l.File, ctx.Err())
	}
}

// refresh asks execution-controller whether the kept copy of the link's
// input is the stored version, and keeps the stored file when it is not. A
// file no longer stored drops the copy. It returns the version of the copy
// it left kept and the stamp execution-controller keeps beside it.
func (s *Service) refresh(ctx context.Context, l filelink.Link) (string, string, error) {
	have := ""
	if body, version, ok, err := s.cache.Open(l.CacheKey); err == nil && ok {
		have = version
		_ = body.Close()
	}
	release, err := s.slot(ctx)
	if err != nil {
		return "", "", err
	}
	defer release()
	f, err := s.files.Fetch(ctx, l.Attempt, l.File, have)
	if err != nil {
		return "", "", fmt.Errorf("%w: fetch %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	switch {
	case f.Refused != "":
		return "", "", fmt.Errorf("%w: execution-controller refused %s of attempt %s: %s", filelink.ErrRefused, l.File, l.Attempt, f.Refused)
	case f.Absent:
		if err := s.cache.Drop(l.CacheKey); err != nil {
			s.logger.Warn("Dropping the kept copy of a file no longer stored failed", "cache_key", l.CacheKey, "error", err)
		}
		return "", "", fmt.Errorf("%w: %s of attempt %s", ports.ErrFileAbsent, l.File, l.Attempt)
	case f.Unchanged:
		return have, f.Stamp, nil
	}
	defer func() { _ = f.Body.Close() }()
	if err := s.cache.Keep(l.CacheKey, f.Version, int64(min(f.Size, uint64(math.MaxInt64))), f.Body); err != nil { //nolint:gosec // G115: min keeps it within int64.
		if errors.Is(err, ports.ErrTooLargeToKeep) || errors.Is(err, ports.ErrNoRoomNow) {
			return "", "", err
		}
		return "", "", fmt.Errorf("%w: keep %s of attempt %s: %v", ports.ErrFileUnavailable, l.File, l.Attempt, err)
	}
	s.logger.Info("Kept a copy of a file that never changes", "cache_key", l.CacheKey, "version", f.Version, "bytes", f.Size)
	return f.Version, f.Stamp, nil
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
// stage-out step staged out, with the stamps the worker made of it (under the
// output's stamp name, or, for an archive, of each member under
// recipe.StampName.Member of its name; none for an output that names no stamp
// name), each tried again with a growing wait
// until it is stored, refused, or ctx ends, and returns what became of each
// output, in the order of outputs: stored with its location, or missing with
// why (an output the worker cannot stamp is never handed over); an optional
// output the containers did not write is left out. It keeps what it holds of
// the attempt until Release.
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
	stamps, err := s.stampOutput(att, out)
	if err != nil {
		end.Detail = err.Error()
		return end, true
	}
	wait := time.Second
	for {
		location, refused, err := s.deliver(ctx, att, out.ID, stamps)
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

// stampOutput returns the stamps of the output out held for att: one of the
// whole file under out's stamp name, or, for an archive, one of each regular
// member under that name's Member of the member's name; none for an output
// that names no stamp name.
func (s *Service) stampOutput(att string, out recipe.File) ([]stamp.Made, error) {
	if !out.StampName.Named() {
		return nil, nil
	}
	stamper, ok := s.stamps.Stamper()
	if !ok {
		return nil, errors.New("the worker holds no stamp key it can use, so it cannot stamp it")
	}
	body, held, err := s.spool.Open(att, out.ID)
	switch {
	case err != nil:
		return nil, fmt.Errorf("the worker could not read what the stage-out step handed it to stamp it: %w", err)
	case !held:
		return nil, errors.New("the worker holds nothing the stage-out step handed it to stamp")
	}
	defer func() { _ = body.Close() }()
	if !out.Archive {
		made, err := stamper.Make(out.StampName, body)
		if err != nil {
			return nil, fmt.Errorf("the worker could not stamp it: %w", err)
		}
		return []stamp.Made{{Stamp: made}}, nil
	}
	var stamps []stamp.Made
	tr := tar.NewReader(body)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return stamps, nil
		}
		if err != nil {
			return nil, fmt.Errorf("the worker could not read it as a tar archive to stamp its members: %w", err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		made, err := stamper.Make(out.StampName.Member(h.Name), tr)
		if err != nil {
			return nil, fmt.Errorf("the worker could not read it as a tar archive to stamp its members: %w", err)
		}
		stamps = append(stamps, stamp.Made{Member: h.Name, Stamp: made})
	}
}

// deliver hands over the held output, with its stamps, once, in one
// transfer.
func (s *Service) deliver(ctx context.Context, att, file string, stamps []stamp.Made) (string, string, error) {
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
	return s.files.DeliverOutput(ctx, att, file, body, stamps)
}
