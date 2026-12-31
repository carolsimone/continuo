package files_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/adapters/diskfiles"
	"github.com/carolsimone/continuo/worker/domain/attempt"
	"github.com/carolsimone/continuo/worker/domain/filelink"
	"github.com/carolsimone/continuo/worker/domain/stamp"
	"github.com/carolsimone/continuo/worker/service/files"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pods are the pod addresses of each Job.
type pods map[string][]string

func (p pods) PodAddresses(_ context.Context, job string) ([]string, error) { return p[job], nil }

// store is execution-controller as the worker reaches it: one stored file per
// attempt and file id, with a version, and the outputs it was handed.
type store struct {
	mu      sync.Mutex
	stored  map[string][]byte
	version map[string]string
	// stamps is the stamp kept beside each stored file, and handed the stamps
	// the worker made of each output it was handed, by attempt and file.
	stamps    map[string]string
	handed    map[string][]stamp.Made
	downloads atomic.Int32
	fetches   atomic.Int32
	inFlight  atomic.Int32
	maxFlight atomic.Int32
	// hold keeps every Fetch waiting until it is closed, when set.
	hold     chan struct{}
	outputs  map[string][]byte
	refuse   string
	failures int
}

func newStore() *store {
	return &store{stored: map[string][]byte{}, version: map[string]string{}, outputs: map[string][]byte{},
		stamps: map[string]string{}, handed: map[string][]stamp.Made{}}
}

// stamped keeps body at version with the stamp beside it.
func (s *store) stamped(file string, body []byte, version, stamp string) {
	s.put(file, body, version)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stamps[file] = stamp
}

// stampsOf returns the stamps the worker handed with the output file of att.
func (s *store) stampsOf(att, file string) []stamp.Made {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.handed[att+"/"+file]
}

func (s *store) put(file string, body []byte, version string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stored[file], s.version[file] = body, version
}

func (s *store) DeliverLog(context.Context, string, io.Reader) (string, string, error) {
	return "", "", nil
}

func (s *store) Fetch(ctx context.Context, _, file, have string) (ports.Fetched, error) {
	s.fetches.Add(1)
	n := s.inFlight.Add(1)
	defer s.inFlight.Add(-1)
	for {
		m := s.maxFlight.Load()
		if n <= m || s.maxFlight.CompareAndSwap(m, n) {
			break
		}
	}
	if s.hold != nil {
		select {
		case <-s.hold:
		case <-ctx.Done():
			return ports.Fetched{}, ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	body, ok := s.stored[file]
	switch {
	case !ok:
		return ports.Fetched{Absent: true}, nil
	case have == s.version[file]:
		return ports.Fetched{Unchanged: true, Version: have, Stamp: s.stamps[file]}, nil
	}
	s.downloads.Add(1)
	return ports.Fetched{Version: s.version[file], Size: uint64(len(body)), Body: io.NopCloser(bytes.NewReader(body)),
		Stamp: s.stamps[file]}, nil
}

func (s *store) DeliverOutput(_ context.Context, att, file string, body io.Reader, stamps []stamp.Made) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failures > 0 {
		s.failures--
		return "", "", errors.New("execution-controller cannot be reached")
	}
	if s.refuse != "" {
		return "", s.refuse, nil
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return "", "", err
	}
	s.outputs[att+"/"+file] = data
	s.handed[att+"/"+file] = stamps
	return "s3://continuo/" + att + "/" + file, "", nil
}

// memCache is the worker's file cache, in memory.
type memCache struct {
	mu    sync.Mutex
	files map[string][]byte
	vers  map[string]string
	limit int
	// noRoom makes every Keep find no room, as while other copies are
	// written.
	noRoom bool
}

func newMemCache() *memCache {
	return &memCache{files: map[string][]byte{}, vers: map[string]string{}, limit: 1 << 30}
}

func (c *memCache) Open(key string) (io.ReadSeekCloser, string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	body, ok := c.files[key]
	if !ok {
		return nil, "", false, nil
	}
	return readSeekNopCloser{bytes.NewReader(body)}, c.vers[key], true, nil
}

// readSeekNopCloser is a copy in memory read as the disk cache's file is.
type readSeekNopCloser struct{ *bytes.Reader }

func (readSeekNopCloser) Close() error { return nil }

func (c *memCache) Keep(key, version string, size int64, body io.Reader) error {
	if size > int64(c.limit) {
		return ports.ErrTooLargeToKeep
	}
	if c.noRoom {
		return ports.ErrNoRoomNow
	}
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.files[key], c.vers[key] = data, version
	return nil
}

func (c *memCache) Drop(key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.files, key)
	return nil
}

// memSpool is the worker's output spool, in memory.
type memSpool struct {
	mu   sync.Mutex
	held map[string][]byte
}

func (s *memSpool) Hold(att, file string, body io.Reader, limit int64) error {
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > limit {
		return ports.ErrTooLarge
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.held[att+"/"+file] = data
	return nil
}

func (s *memSpool) Open(att, file string) (io.ReadCloser, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.held[att+"/"+file]
	return io.NopCloser(bytes.NewReader(data)), ok, nil
}

func (s *memSpool) Attempts() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for k := range s.held {
		att := k[:strings.Index(k, "/")]
		if !seen[att] {
			seen[att] = true
			out = append(out, att)
		}
	}
	return out, nil
}

func (s *memSpool) Release(att string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.held {
		if len(k) > len(att) && k[:len(att)+1] == att+"/" {
			delete(s.held, k)
		}
	}
	return nil
}

const (
	jobX = "prod-sales-orders-3f9c2a-a2"
	jobY = "prod-sales-customers-7d21e0-a1"
	podX = "10.244.0.17"
	podY = "10.244.0.18"
)

type fixture struct {
	svc    *files.Service
	links  filelink.Signer
	store  *store
	cache  *memCache
	spool  *memSpool
	stamps *stamp.Keyring
	// buffers are the worker's buffers of inputs it checks before it
	// serves them, in a folder of the test's.
	buffers ports.Buffers
	expiry  time.Time
}

func newFixture(t *testing.T, cfg files.Config) *fixture {
	t.Helper()
	return newFixtureBuffering(t, cfg, 64<<20)
}

// newFixtureBuffering is newFixture with buffers on disk that may hold
// bufferBytes at once.
func newFixtureBuffering(t *testing.T, cfg files.Config, bufferBytes int64) *fixture {
	t.Helper()
	if cfg.PodWait == 0 {
		cfg.PodWait = 300 * time.Millisecond
	}
	key, err := filelink.NewKey()
	require.NoError(t, err)
	links, err := filelink.NewSigner(key)
	require.NoError(t, err)
	buffers, err := diskfiles.NewBuffers(t.TempDir(), bufferBytes)
	require.NoError(t, err)
	f := &fixture{links: links, store: newStore(), cache: newMemCache(), spool: &memSpool{held: map[string][]byte{}},
		stamps: &stamp.Keyring{}, buffers: buffers, expiry: time.Now().Add(time.Hour)}
	f.stamps.Set(acmeStamper(t, 1))
	f.svc = files.New(context.Background(), cfg, links, pods{jobX: {podX}, jobY: {podY}}, f.store, f.cache, f.spool, f.buffers,
		f.stamps, slog.New(slog.DiscardHandler))
	return f
}

// acmeStamper is the stamper of the key of key's byte, for tenant acme.
func acmeStamper(t testing.TB, key byte) stamp.Stamper {
	t.Helper()
	s, err := stamp.NewStamper(bytes.Repeat([]byte{key}, stamp.KeyBytes), "acme")
	require.NoError(t, err)
	return s
}

func (f *fixture) parseCacheLink(job string) string {
	return f.links.Token(filelink.Link{Job: job, Attempt: "attempt-" + job, File: "parse-cache",
		CacheKey: "parse-cache/sales/sha256-4be1", Expires: f.expiry})
}

func read(t *testing.T, body io.ReadCloser) []byte {
	t.Helper()
	defer func() { _ = body.Close() }()
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	return data
}

// A link of Job X works for a pod of Job X and for nobody else: a pod of Job
// Y, an address of no pod, or anyone after the link's time.
func TestALinkOfJobXWorksOnlyForAPodOfJobXUntilItsTime(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.put("parse-cache", []byte("cache"), "v1")
	token := f.parseCacheLink(jobX)

	body, err := f.svc.OpenInput(context.Background(), token, podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("cache"), read(t, body))

	_, err = f.svc.OpenInput(context.Background(), token, podY)
	require.ErrorIs(t, err, filelink.ErrRefused, "a pod of Job Y holds Job X's link")
	_, err = f.svc.OpenInput(context.Background(), token, "10.244.0.99")
	require.ErrorIs(t, err, filelink.ErrRefused)

	expired := f.links.Token(filelink.Link{Job: jobX, Attempt: "attempt-" + jobX, File: "parse-cache", Expires: time.Now().Add(-time.Second)})
	_, err = f.svc.OpenInput(context.Background(), expired, podX)
	require.ErrorIs(t, err, filelink.ErrExpired)
}

// A link names its direction: an input's link stages nothing out, and an
// output's link reads nothing.
func TestALinkWorksOnlyInItsDirection(t *testing.T) {
	f := newFixture(t, files.Config{})
	in := f.parseCacheLink(jobX)
	out := f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: "manifest", Out: true, Expires: f.expiry})

	require.ErrorIs(t, f.svc.ReceiveOutput(context.Background(), in, podX, bytes.NewReader([]byte("x"))), filelink.ErrRefused)
	_, err := f.svc.OpenInput(context.Background(), out, podX)
	require.ErrorIs(t, err, filelink.ErrRefused)
}

// Fifty pods of one release read the parse cache at once, and again later:
// execution-controller sends its bytes once.
func TestFiftyPodsOfOneReleaseCauseOneDownload(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.put("parse-cache", bytes.Repeat([]byte("p"), 1<<20), "v1")
	addrs := pods{}
	for i := range 50 {
		addrs[jobOf(i)] = []string{podOf(i)}
	}
	f.svc = files.New(context.Background(), files.Config{PodWait: 300 * time.Millisecond}, f.links, addrs, f.store, f.cache, f.spool,
		f.buffers, f.stamps, slog.New(slog.DiscardHandler))

	f.store.hold = make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for i := range 50 {
		wg.Go(func() {
			body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobOf(i)), podOf(i))
			if err == nil {
				if data, readErr := io.ReadAll(body); readErr != nil || len(data) != 1<<20 {
					err = errors.New("the pod read another file")
				}
				_ = body.Close()
			}
			errs <- err
		})
	}
	require.Eventually(t, func() bool { return f.store.fetches.Load() == 1 }, 5*time.Second, time.Millisecond)
	close(f.store.hold)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, int32(1), f.store.downloads.Load(), "the fifty pods at once cause one download")

	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobOf(0)), podOf(0))
	require.NoError(t, err)
	_ = read(t, body)
	assert.Equal(t, int32(1), f.store.downloads.Load(), "a later pod reads the kept copy once it is confirmed unchanged")
}

func jobOf(i int) string { return fmt.Sprintf("prod-sales-node-%d", i) }
func podOf(i int) string { return fmt.Sprintf("10.244.1.%d", i+1) }

// A stored file that changed is downloaded again, and one that is no longer
// stored is absent and its copy is dropped.
func TestAChangedFileIsDownloadedAgainAndAGoneOneIsAbsent(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.put("parse-cache", []byte("first"), "v1")
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("first"), read(t, body))

	f.store.put("parse-cache", []byte("second"), "v2")
	body, err = f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("second"), read(t, body))
	assert.Equal(t, int32(2), f.store.downloads.Load())

	f.store.mu.Lock()
	delete(f.store.stored, "parse-cache")
	f.store.mu.Unlock()
	_, err = f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.ErrorIs(t, err, ports.ErrFileAbsent)
	_, _, kept, _ := f.cache.Open("parse-cache/sales/sha256-4be1")
	assert.False(t, kept, "the copy of a file no longer stored is dropped")
}

// A file larger than the cache's limit is served straight from
// execution-controller.
func TestAFileTooLargeToKeepIsServedWithoutACopy(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.cache.limit = 3
	f.store.put("parse-cache", []byte("larger"), "v1")
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("larger"), read(t, body))
	first := f.store.downloads.Load()

	body, err = f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("larger"), read(t, body))
	assert.Equal(t, first+1, f.store.downloads.Load(), "a key known too large to keep is fetched once per request, with no try at keeping it")
}

// No more transfers to and from execution-controller run at once than the
// worker's cap.
func TestTransfersAreCappedPerWorker(t *testing.T) {
	f := newFixture(t, files.Config{Streams: 2})
	f.store.put("spec", []byte("spec"), "v1")
	f.store.hold = make(chan struct{})
	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			token := f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: "spec", Expires: f.expiry})
			if body, err := f.svc.OpenInput(context.Background(), token, podX); err == nil {
				_, _ = io.ReadAll(body)
				_ = body.Close()
			}
		})
	}
	require.Eventually(t, func() bool { return f.store.inFlight.Load() == 2 }, 5*time.Second, time.Millisecond)
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, int32(2), f.store.inFlight.Load(), "the other four wait for a free transfer")
	close(f.store.hold)
	wg.Wait()
	assert.Equal(t, int32(2), f.store.maxFlight.Load())
	assert.Equal(t, int32(6), f.store.fetches.Load())
}

// Every output the stage-out step handed over is stored, and the record says
// what became of each one the recipe names.
func TestStoreHandsOverTheOutputsAndSaysWhatIsMissing(t *testing.T) {
	f := newFixture(t, files.Config{})
	ctx := context.Background()
	link := func(file string) string {
		return f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: file, Out: true, Expires: f.expiry})
	}
	require.NoError(t, f.svc.ReceiveOutput(ctx, link("manifest"), podX, bytes.NewReader([]byte("{}"))))
	f.store.failures = 1

	ends := f.svc.Store(ctx, "a", []recipe.File{{ID: "manifest"}, {ID: "extras"}, {ID: "sql", Optional: true}, {ID: "notes", Optional: true}},
		[]attempt.FileEnd{
			{File: "extras", Output: true, State: pkgmodel.WorkerFileStateAbsent, Detail: "the containers did not write /work/extras.json"},
			{File: "notes", Output: true, State: pkgmodel.WorkerFileStateAbsent, Detail: "the containers did not write /work/notes.txt"},
		})
	assert.Equal(t, []attempt.FileEnd{
		{File: "manifest", Output: true, State: pkgmodel.WorkerFileStateStored, Location: "s3://continuo/a/manifest"},
		{File: "extras", Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "the containers did not write /work/extras.json"},
		{File: "sql", Output: true, State: pkgmodel.WorkerFileStateMissing, Detail: "the stage-out step did not hand it to the worker"},
	}, ends, "an optional output the containers did not write is not missing")
	assert.Equal(t, []byte("{}"), f.store.outputs["a/manifest"], "a transfer that failed is tried again")
	_, held, _ := f.spool.Open("a", "manifest")
	assert.True(t, held, "Store keeps the held outputs, so a record built again finds them")
	require.NoError(t, f.svc.Release("a"))
	_, held, _ = f.spool.Open("a", "manifest")
	assert.False(t, held, "Release removes them")
}

func TestStoreGivesUpOnARefusalAndWhenItsTimeRunsOut(t *testing.T) {
	f := newFixture(t, files.Config{})
	link := f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: "manifest", Out: true, Expires: f.expiry})
	require.NoError(t, f.svc.ReceiveOutput(context.Background(), link, podX, bytes.NewReader([]byte("{}"))))
	f.store.refuse = "attempt a is not an attempt of worker w"
	ends := f.svc.Store(context.Background(), "a", []recipe.File{{ID: "manifest"}}, nil)
	assert.Equal(t, "execution-controller refused it: attempt a is not an attempt of worker w", ends[0].Detail)

	require.NoError(t, f.svc.ReceiveOutput(context.Background(), link, podX, bytes.NewReader([]byte("{}"))))
	f.store.refuse, f.store.failures = "", 1000
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	ends = f.svc.Store(ctx, "a", []recipe.File{{ID: "manifest"}}, nil)
	assert.Equal(t, pkgmodel.WorkerFileStateMissing, ends[0].State)
	assert.Contains(t, ends[0].Detail, "could not be stored in time")
}

func TestAnOutputOverTheLimitIsRefused(t *testing.T) {
	f := newFixture(t, files.Config{})
	link := f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: "manifest", Out: true, Expires: f.expiry})
	err := f.svc.ReceiveOutput(context.Background(), link, podX, io.LimitReader(zeros{}, 1<<30+1))
	require.ErrorIs(t, err, ports.ErrTooLarge)
}

type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

// lateAddress shows the pod's address only from its third read on, as the
// API shows a pod's address a moment after its first container started.
type lateAddress struct{ reads atomic.Int32 }

func (l *lateAddress) PodAddresses(context.Context, string) ([]string, error) {
	if l.reads.Add(1) < 3 {
		return nil, nil
	}
	return []string{podX}, nil
}

// A pod whose address Kubernetes does not show yet is waited for, a few
// seconds at most, before its link is refused.
func TestAPodWhoseAddressShowsLateIsWaitedFor(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.put("parse-cache", []byte("cache"), "v1")
	late := &lateAddress{}
	f.svc = files.New(context.Background(), files.Config{PodWait: time.Second}, f.links, late, f.store, f.cache, f.spool, f.buffers,
		f.stamps, slog.New(slog.DiscardHandler))
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	assert.Equal(t, []byte("cache"), read(t, body))

	start := time.Now()
	_, err = f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podY)
	require.ErrorIs(t, err, filelink.ErrRefused)
	waited := time.Since(start)
	assert.GreaterOrEqual(t, waited, time.Second, "it waited for the address before it refused")
	assert.Less(t, waited, 3*time.Second, "a pod that is no pod of the Job is refused once the wait is over")
}

// Kubernetes can show a pod's address many seconds after its first container
// started, as when 50 Jobs start at once on one machine, so a worker with no
// PodWait set still serves a pod whose address shows 20 seconds late.
func TestAPodWhoseAddressShowsManySecondsLateIsServed(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.store.put("parse-cache", []byte("cache"), "v1")
	// Each look at the clock is 5 seconds later, and the third read of the
	// pods, the first that shows the address, comes after 15 to 20 seconds.
	now := time.Now()
	clock := func() time.Time { now = now.Add(5 * time.Second); return now }
	f.svc = files.New(context.Background(), files.Config{}, f.links, &lateAddress{}, f.store, f.cache, f.spool, f.buffers,
		f.stamps, slog.New(slog.DiscardHandler))
	files.SetClock(f.svc, clock)

	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)

	require.NoError(t, err)
	assert.Equal(t, []byte("cache"), read(t, body))
}

// At start-up the worker releases the outputs it held for attempts whose Job
// is gone, which no exit record will hand on.
func TestPruneOutputsReleasesTheOutputsOfAttemptsNoLongerHeld(t *testing.T) {
	f := newFixture(t, files.Config{})
	for _, att := range []string{"kept", "gone"} {
		link := f.links.Token(filelink.Link{Job: jobX, Attempt: att, File: "manifest", Out: true, Expires: f.expiry})
		require.NoError(t, f.svc.ReceiveOutput(context.Background(), link, podX, bytes.NewReader([]byte("{}"))))
	}
	require.NoError(t, f.svc.PruneOutputs(context.Background(), listed{{Attempt: "kept"}}))
	_, kept, _ := f.spool.Open("kept", "manifest")
	_, gone, _ := f.spool.Open("gone", "manifest")
	assert.True(t, kept)
	assert.False(t, gone)
}

// The log of an attempt takes one of the transfers that may run at once, as
// every other file does.
func TestALogTakesATransfer(t *testing.T) {
	f := newFixture(t, files.Config{Streams: 1})
	f.store.put("spec", []byte("spec"), "v1")
	f.store.hold = make(chan struct{})
	token := f.links.Token(filelink.Link{Job: jobX, Attempt: "a", File: "spec", Expires: f.expiry})
	go func() {
		if body, err := f.svc.OpenInput(context.Background(), token, podX); err == nil {
			_ = body.Close()
		}
	}()
	require.Eventually(t, func() bool { return f.store.inFlight.Load() == 1 }, 5*time.Second, time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, _, err := f.svc.DeliverLog(ctx, "a", strings.NewReader("log"))
	require.ErrorIs(t, err, ports.ErrFileUnavailable, "the log waits for the one transfer, held by the input")
	close(f.store.hold)
}

// A key found too large to keep is tried again once tooLargeKeep passed: a
// key that names an image by tag can come to name a smaller file.
func TestAKeyFoundTooLargeIsTriedAgainLater(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.expiry = time.Now().Add(24 * time.Hour)
	f.cache.limit = 3
	f.store.put("parse-cache", []byte("larger"), "v1")
	now := time.Now()
	files.SetClock(f.svc, func() time.Time { return now })
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	_ = read(t, body)

	f.cache.limit = 1 << 20
	now = now.Add(2 * time.Hour)
	body, err = f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	_ = read(t, body)
	_, _, kept, _ := f.cache.Open("parse-cache/sales/sha256-4be1")
	assert.True(t, kept, "the key is kept once its file fits")
}

// listed are the Jobs the worker lists.
type listed []ports.HeldJob

func (l listed) List(context.Context) ([]ports.HeldJob, error) { return l, nil }

// A file the copies being written leave no room for is served without a
// copy to every pod that waits for it, and its key is tried again at the next
// request, not remembered as too large.
func TestAFileWithNoRoomNowIsServedAndTriedAgainNextTime(t *testing.T) {
	f := newFixture(t, files.Config{})
	f.cache.noRoom = true
	f.store.put("parse-cache", []byte("cache"), "v1")
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
			if assert.NoError(t, err) {
				assert.Equal(t, []byte("cache"), read(t, body))
			}
		})
	}
	wg.Wait()

	f.cache.mu.Lock()
	f.cache.noRoom = false
	f.cache.mu.Unlock()
	body, err := f.svc.OpenInput(context.Background(), f.parseCacheLink(jobX), podX)
	require.NoError(t, err)
	_ = read(t, body)
	_, _, kept, _ := f.cache.Open("parse-cache/sales/sha256-4be1")
	assert.True(t, kept, "once there is room the copy is kept")
}
