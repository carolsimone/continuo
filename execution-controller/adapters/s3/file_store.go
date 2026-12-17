package s3

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"unicode"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/objectstore/sealed"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// FileObjects is the object store roles FileStore uses.
type FileObjects interface {
	objectstore.Stater
	objectstore.StreamReader
	objectstore.StreamWriter
	objectstore.Writer
}

// The bounds of WriteFolder: a member larger than maxMemberBytes makes the
// archive invalid (a node's compiled code is far smaller, and the compile's
// extras script keeps each seed check file under it); at most
// memberWriters members of one archive are stored at once, so a project of
// thousands of nodes is stored within the worker's wait for its outputs; and
// the members of every archive being stored hold at most heldMemberBytes in
// memory together, since a member is read only once a writer and its share of
// that budget are free for it.
const (
	maxMemberBytes  = 64 << 20
	memberWriters   = 16
	heldMemberBytes = 64 << 20
)

// stampMetadata is the metadata key of the object a file is kept in that
// holds the stamp the worker made of the file: the stamp is written with the
// object and replaced with it, so it always belongs to the bytes beside it.
const stampMetadata = "continuo-stamp"

// stamped is the write option that keeps stamp beside the object, none for
// an empty stamp.
func stamped(stamp string) []objectstore.WriteOption {
	if stamp == "" {
		return nil
	}
	return []objectstore.WriteOption{objectstore.WithMetadata(map[string]string{stampMetadata: stamp})}
}

// endMarkerBytes is the length of the two zero blocks that end a tar archive.
const endMarkerBytes = 2 * 512

// FileStore implements ports.FileStore on object storage: a location is an
// s3:// URI, and a file is written as a stream.
type FileStore struct {
	objects FileObjects
	budget  *byteBudget
}

var _ ports.FileStore = (*FileStore)(nil)

// NewFileStore returns the FileStore over objects.
func NewFileStore(objects FileObjects) *FileStore {
	return &FileStore{objects: objects, budget: newByteBudget(heldMemberBytes)}
}

// parseLocation reads a location once; one that names no object, a key in
// the tenants' folder that names no tenant included, is
// ports.ErrFileLocationInvalid.
func parseLocation(location string) (objectstore.Ref, error) {
	ref, err := objectstore.ParseRef(location)
	if err == nil {
		err = ref.Validate()
	}
	if errors.Is(err, objectstore.ErrInvalidRef) {
		return objectstore.Ref{}, fmt.Errorf("%w: %s", ports.ErrFileLocationInvalid, location)
	}
	if err != nil {
		return objectstore.Ref{}, err
	}
	if strings.HasPrefix(ref.Key, tenantfiles.Root) {
		if _, err := tenantfiles.TenantOf(ref.Key); err != nil {
			return objectstore.Ref{}, fmt.Errorf("%w: %s: %v", ports.ErrFileLocationInvalid, location, err)
		}
	}
	return ref, nil
}

// Version implements ports.FileStore with the object's version, its size
// and the stamp in its metadata.
func (s *FileStore) Version(ctx context.Context, location string) (string, int64, string, error) {
	ref, err := parseLocation(location)
	if err != nil {
		return "", 0, "", err
	}
	v, err := s.objects.Stat(ctx, ref)
	switch {
	case errors.Is(err, objectstore.ErrNotFound):
		return "", 0, "", fmt.Errorf("%w: %s", ports.ErrFileNotStored, location)
	case errors.Is(err, objectstore.ErrInvalidRef):
		return "", 0, "", fmt.Errorf("%w: %s", ports.ErrFileLocationInvalid, location)
	case errors.Is(err, sealed.ErrUnreadable):
		return "", 0, "", fmt.Errorf("%w: %s: %v", ports.ErrFileUnreadable, location, err)
	}
	if err != nil {
		return "", 0, "", err
	}
	return v.Version, v.Size, v.Metadata[stampMetadata], nil
}

// Open implements ports.FileStore.
func (s *FileStore) Open(ctx context.Context, location string) (io.ReadCloser, error) {
	ref, err := parseLocation(location)
	if err != nil {
		return nil, err
	}
	body, err := s.objects.GetStream(ctx, ref)
	if errors.Is(err, objectstore.ErrNotFound) {
		return nil, fmt.Errorf("%w: %s", ports.ErrFileNotStored, location)
	}
	if err != nil {
		return nil, err
	}
	return &openedFile{ReadCloser: body, location: location}, nil
}

// openedFile is the body of a stored file, whose read of a part that does
// not open with the tenant's key fails with ports.ErrFileUnreadable.
type openedFile struct {
	io.ReadCloser
	location string
}

func (f *openedFile) Read(p []byte) (int, error) {
	n, err := f.ReadCloser.Read(p)
	if errors.Is(err, sealed.ErrUnreadable) {
		return n, fmt.Errorf("%w: %s: %v", ports.ErrFileUnreadable, f.location, err)
	}
	return n, err
}

// Write implements ports.FileStore with one streamed upload, its stamp in
// the object's metadata, aborted when body fails.
func (s *FileStore) Write(ctx context.Context, location string, body io.Reader, stamp string) error {
	ref, err := parseLocation(location)
	if err != nil {
		return err
	}
	w, err := s.objects.OpenWriter(ctx, ref, "application/octet-stream", stamped(stamp)...)
	if err != nil {
		return fmt.Errorf("open %s: %w", location, err)
	}
	defer func() { _ = w.Abort() }()
	if _, err := io.Copy(w, body); err != nil {
		return fmt.Errorf("write %s: %w", location, err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("store %s: %w", location, err)
	}
	return nil
}

// WriteFolder implements ports.FileStore: it reads the tar archive member by
// member and stores each one as an object of its own under location, its stamp
// in the object's metadata, up to memberWriters at once. A member of a
// ports.PacedReader waits for its bytes to be let move before it takes its
// share of the memory budget, so it holds none while its tenant's quota
// holds it back. An archive is whole
// only when its two end markers follow its last member and nothing but zero
// padding follows them up to the end of the delivery. A delivery that fails
// while it is read is an error to try again, never an invalid archive.
func (s *FileStore) WriteFolder(ctx context.Context, tenant, location string, archive io.Reader, stamps map[string]string) (int, error) {
	if !strings.HasSuffix(location, "/") {
		return 0, fmt.Errorf("%w: %s is no folder", ports.ErrFileLocationInvalid, location)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		failed  error
		stored  int
		writers = make(chan struct{}, memberWriters)
	)
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if failed == nil {
			failed = err
			cancel()
		}
	}
	ar := &archiveReader{r: archive}
	tr := tar.NewReader(ar)
	for ctx.Err() == nil {
		before := ar.read
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			if err := ar.end(before); err != nil {
				fail(err)
			}
			break
		}
		if err != nil {
			fail(ar.cause(fmt.Errorf("%w: read the archive: %v", ports.ErrFileArchiveInvalid, err)))
			break
		}
		ref, err := memberRef(h, location)
		if err != nil {
			fail(err)
			break
		}
		select {
		case writers <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		if paced, ok := archive.(ports.PacedReader); ok {
			if err := paced.PayAhead(ctx, h.Size); err != nil {
				<-writers
				fail(err)
				break
			}
		}
		held, err := s.budget.acquire(ctx, tenant, h.Size)
		if err != nil {
			<-writers
			continue
		}
		body := make([]byte, h.Size)
		if _, err := io.ReadFull(tr, body); err != nil {
			s.budget.release(tenant, held)
			<-writers
			fail(ar.cause(fmt.Errorf("%w: read member %q: %v", ports.ErrFileArchiveInvalid, h.Name, err)))
			break
		}
		wg.Add(1)
		go func(name string) {
			defer func() { s.budget.release(tenant, held); <-writers; wg.Done() }()
			if err := s.objects.Put(ctx, ref, body, "application/octet-stream", stamped(stamps[name])...); err != nil {
				fail(fmt.Errorf("store member %s of %s: %w", name, location, err))
				return
			}
			mu.Lock()
			stored++
			mu.Unlock()
		}(h.Name)
	}
	wg.Wait()
	if failed == nil && ctx.Err() != nil {
		failed = ctx.Err()
	}
	return stored, failed
}

// memberRef is the object the member h is kept as in the folder location: h
// is a regular file whose name is a plain file name, of at most
// maxMemberBytes; any other member is ports.ErrFileArchiveInvalid.
func memberRef(h *tar.Header, location string) (objectstore.Ref, error) {
	switch {
	case h.Typeflag != tar.TypeReg:
		return objectstore.Ref{}, fmt.Errorf("%w: member %q is no regular file", ports.ErrFileArchiveInvalid, h.Name)
	case !plainFileName(h.Name):
		return objectstore.Ref{}, fmt.Errorf("%w: member %q is no plain file name", ports.ErrFileArchiveInvalid, h.Name)
	case h.Size > maxMemberBytes:
		return objectstore.Ref{}, fmt.Errorf("%w: member %q holds %d bytes, more than %d", ports.ErrFileArchiveInvalid, h.Name, h.Size, maxMemberBytes)
	}
	ref, err := parseLocation(location + h.Name)
	if err != nil {
		return objectstore.Ref{}, fmt.Errorf("%w: member %q names no object: %v", ports.ErrFileArchiveInvalid, h.Name, err)
	}
	return ref, nil
}

// archiveReader reads a delivered archive and keeps what tells a whole
// archive from a cut one, and a broken delivery from a broken archive: how
// many bytes it read, how many zero bytes its last bytes were, and the first
// error of the delivery other than its end.
type archiveReader struct {
	r        io.Reader
	read     int64
	zeroTail int64
	err      error
}

func (a *archiveReader) Read(p []byte) (int, error) {
	n, err := a.r.Read(p)
	a.read += int64(n)
	for _, b := range p[:n] {
		if b == 0 {
			a.zeroTail++
		} else {
			a.zeroTail = 0
		}
	}
	if err != nil && !errors.Is(err, io.EOF) && a.err == nil {
		a.err = err
	}
	return n, err
}

// cause is err, unless the delivery itself failed: then it is the
// delivery's error, which trying again can pass.
func (a *archiveReader) cause(err error) error {
	if a.err != nil {
		return fmt.Errorf("read the archive: %w", a.err)
	}
	return err
}

// end checks the end of the archive, which the tar reader reported after
// reading from the offset before: everything it read there is zero and holds
// the two end markers, and the rest of the delivery is zero padding. In a
// whole archive the reader reads there only the last member's padding and
// the end markers; it also reports the end when the delivery ends after a
// member's padding, after a lone zero block, or after a member's extended
// header or long-name record, and each of those reads too little or bytes
// that are not zero.
func (a *archiveReader) end(before int64) error {
	if a.read-before < endMarkerBytes || a.zeroTail < a.read-before {
		return fmt.Errorf("%w: the archive ends without its end markers", ports.ErrFileArchiveInvalid)
	}
	ended := a.read
	if _, err := io.Copy(io.Discard, a); err != nil {
		return a.cause(fmt.Errorf("read past the archive's end: %w", err))
	}
	if a.zeroTail < a.read-ended {
		return fmt.Errorf("%w: data follows the archive's end markers", ports.ErrFileArchiveInvalid)
	}
	return nil
}

// byteBudget is a number of bytes the archives being stored share: a member
// takes its size from it before it is read and gives it back once stored.
// Waiters are served in turn: the tenant holding the least of the budget
// first, so one tenant's large archives never keep another tenant's waiting
// behind every member of theirs, and in arrival order within a tenant. The
// waiter served next waits until enough of the budget is free, so a large
// member is overtaken only by the members of a tenant that holds less of the
// budget than its own, never by later members of its own tenant or of one
// holding as much.
type byteBudget struct {
	mu      sync.Mutex
	limit   int64
	held    int64
	heldBy  map[string]int64
	waiting []*budgetWaiter
}

// budgetWaiter is a member waiting for n bytes of tenant's; granted closes
// once it holds them.
type budgetWaiter struct {
	tenant  string
	n       int64
	granted chan struct{}
}

func newByteBudget(limit int64) *byteBudget {
	return &byteBudget{limit: limit, heldBy: map[string]int64{}}
}

// acquire takes n bytes of the budget for tenant, waiting for its turn and
// then until they are free, or until ctx ends, and returns how many it took:
// n, or the whole budget when n is more.
func (b *byteBudget) acquire(ctx context.Context, tenant string, n int64) (int64, error) {
	n = min(n, b.limit)
	b.mu.Lock()
	w := &budgetWaiter{tenant: tenant, n: n, granted: make(chan struct{})}
	b.waiting = append(b.waiting, w)
	// The newcomer may be the one served next, its tenant holding the least.
	b.serve()
	b.mu.Unlock()
	select {
	case <-w.granted:
		return n, nil
	case <-ctx.Done():
		b.mu.Lock()
		defer b.mu.Unlock()
		select {
		case <-w.granted:
			// Served while it gave up: it gives the bytes back.
			b.give(tenant, n)
		default:
			b.waiting = slices.DeleteFunc(b.waiting, func(o *budgetWaiter) bool { return o == w })
		}
		b.serve()
		return 0, ctx.Err()
	}
}

// release gives n bytes of tenant's back to the budget and serves the
// waiters it lets in.
func (b *byteBudget) release(tenant string, n int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.give(tenant, n)
	b.serve()
}

// take and give count n bytes held by tenant; the caller holds mu.
func (b *byteBudget) take(tenant string, n int64) {
	b.held += n
	b.heldBy[tenant] += n
}

func (b *byteBudget) give(tenant string, n int64) {
	b.held -= n
	if b.heldBy[tenant] -= n; b.heldBy[tenant] <= 0 {
		delete(b.heldBy, tenant)
	}
}

// serve grants the budget to waiters in turn while the next one's bytes are
// free; the caller holds mu.
func (b *byteBudget) serve() {
	for len(b.waiting) > 0 {
		next := b.next()
		w := b.waiting[next]
		if b.held+w.n > b.limit {
			return
		}
		b.waiting = slices.Delete(b.waiting, next, next+1)
		b.take(w.tenant, w.n)
		close(w.granted)
	}
}

// next is the index of the waiter served next: the earliest waiter of the
// tenant that holds the least of the budget; the caller holds mu.
func (b *byteBudget) next() int {
	best := 0
	for i, w := range b.waiting {
		if b.heldBy[w.tenant] < b.heldBy[b.waiting[best].tenant] {
			best = i
		}
	}
	return best
}

// plainFileName reports whether name names a file in a folder and nothing
// else: not empty, not . or .., with no path separator and no control
// character.
func plainFileName(name string) bool {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\") {
		return false
	}
	return !strings.ContainsFunc(name, unicode.IsControl)
}
