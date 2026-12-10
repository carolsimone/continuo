package s3

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"unicode"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

// FileObjects is the object store roles FileStore uses.
type FileObjects interface {
	objectstore.Stater
	objectstore.StreamReader
	objectstore.StreamWriter
	objectstore.Writer
}

// The bounds of WriteFolder: a member larger than maxMemberBytes makes the
// archive invalid (a node's compiled code is far smaller), and at most
// memberWriters members are stored at once, so a project of thousands of
// nodes is stored within the worker's wait for its outputs while at most
// memberWriters members are held in memory: a member is read only once a
// writer is free for it.
const (
	maxMemberBytes = 64 << 20
	memberWriters  = 16
)

// FileStore implements ports.FileStore on object storage: a location is an
// s3:// URI, and a file is written as a stream.
type FileStore struct {
	objects FileObjects
}

var _ ports.FileStore = (*FileStore)(nil)

// NewFileStore returns the FileStore over objects.
func NewFileStore(objects FileObjects) *FileStore { return &FileStore{objects: objects} }

// parseLocation reads a location once; one that names no object is
// ports.ErrFileLocationInvalid.
func parseLocation(location string) (objectstore.Ref, error) {
	ref, err := objectstore.ParseRef(location)
	if err == nil {
		err = ref.Validate()
	}
	if errors.Is(err, objectstore.ErrInvalidRef) {
		return objectstore.Ref{}, fmt.Errorf("%w: %s", ports.ErrFileLocationInvalid, location)
	}
	return ref, err
}

// Version implements ports.FileStore with the object's version and size.
func (s *FileStore) Version(ctx context.Context, location string) (string, int64, error) {
	ref, err := parseLocation(location)
	if err != nil {
		return "", 0, err
	}
	v, err := s.objects.Stat(ctx, ref)
	switch {
	case errors.Is(err, objectstore.ErrNotFound):
		return "", 0, fmt.Errorf("%w: %s", ports.ErrFileNotStored, location)
	case errors.Is(err, objectstore.ErrInvalidRef):
		return "", 0, fmt.Errorf("%w: %s", ports.ErrFileLocationInvalid, location)
	}
	if err != nil {
		return "", 0, err
	}
	return v.Version, v.Size, nil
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
	return body, err
}

// Write implements ports.FileStore with one streamed upload, aborted when
// body fails.
func (s *FileStore) Write(ctx context.Context, location string, body io.Reader) error {
	ref, err := parseLocation(location)
	if err != nil {
		return err
	}
	w, err := s.objects.OpenWriter(ctx, ref, "application/octet-stream")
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
// member and stores each one as an object of its own under location, up to
// memberWriters at once.
func (s *FileStore) WriteFolder(ctx context.Context, location string, archive io.Reader) (int, error) {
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
	tr := tar.NewReader(archive)
	for ctx.Err() == nil {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			fail(fmt.Errorf("%w: read the archive: %v", ports.ErrFileArchiveInvalid, err))
			break
		}
		select {
		case writers <- struct{}{}:
		case <-ctx.Done():
			continue
		}
		ref, body, err := readMember(h, tr, location)
		if err != nil {
			<-writers
			fail(err)
			break
		}
		wg.Add(1)
		go func(name string) {
			defer func() { <-writers; wg.Done() }()
			if err := s.objects.Put(ctx, ref, body, "application/octet-stream"); err != nil {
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

// readMember reads the member h of tr (memberBody) and the object it is kept
// as in the folder location; a member whose name names no object is
// ports.ErrFileArchiveInvalid.
func readMember(h *tar.Header, tr *tar.Reader, location string) (objectstore.Ref, []byte, error) {
	body, err := memberBody(h, tr)
	if err != nil {
		return objectstore.Ref{}, nil, err
	}
	ref, err := parseLocation(location + h.Name)
	if err != nil {
		return objectstore.Ref{}, nil, fmt.Errorf("%w: member %q names no object: %v", ports.ErrFileArchiveInvalid, h.Name, err)
	}
	return ref, body, nil
}

// memberBody reads the member h of tr, a regular file whose name is a plain
// file name, of at most maxMemberBytes; any other member is
// ports.ErrFileArchiveInvalid.
func memberBody(h *tar.Header, tr *tar.Reader) ([]byte, error) {
	switch {
	case h.Typeflag != tar.TypeReg:
		return nil, fmt.Errorf("%w: member %q is no regular file", ports.ErrFileArchiveInvalid, h.Name)
	case !plainFileName(h.Name):
		return nil, fmt.Errorf("%w: member %q is no plain file name", ports.ErrFileArchiveInvalid, h.Name)
	case h.Size > maxMemberBytes:
		return nil, fmt.Errorf("%w: member %q holds %d bytes, more than %d", ports.ErrFileArchiveInvalid, h.Name, h.Size, maxMemberBytes)
	}
	body, err := io.ReadAll(io.LimitReader(tr, maxMemberBytes))
	if err != nil {
		return nil, fmt.Errorf("%w: read member %q: %v", ports.ErrFileArchiveInvalid, h.Name, err)
	}
	return body, nil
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
