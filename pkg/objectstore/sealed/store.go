package sealed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/carolsimone/continuo/pkg/objectstore"
	"github.com/carolsimone/continuo/pkg/tenantfiles"
)

// Inner is the object store a Store seals into: the client main builds, or
// objectstoretest.Memory in a test.
type Inner interface {
	objectstore.Reader
	objectstore.Writer
	objectstore.StreamReader
	objectstore.StreamWriter
	objectstore.Stater
	objectstore.Deleter
	objectstore.PrefixDeleter
}

// Store is an object store whose objects in a tenant's sealed folders
// (tenantfiles.Sealed) are sealed with that tenant's key: it seals what it
// writes there and opens what it reads there, and tells such an object's
// plaintext size. Every other key, such as a tenant's topologies or a bundle a
// team's CI uploads, it reads and writes as the client does. A component
// reaches object storage through it in place of the client, role by role, so
// the folder a file sits in decides whether it is sealed.
type Store struct {
	inner Inner
	keys  *Keys
}

var (
	_ objectstore.Reader        = (*Store)(nil)
	_ objectstore.Writer        = (*Store)(nil)
	_ objectstore.StreamReader  = (*Store)(nil)
	_ objectstore.StreamWriter  = (*Store)(nil)
	_ objectstore.Stater        = (*Store)(nil)
	_ objectstore.Deleter       = (*Store)(nil)
	_ objectstore.PrefixDeleter = (*Store)(nil)
)

// isSealed reports whether the object at key is kept sealed. A key in the
// folder of every tenant's folder that names no tenant, such as
// tenants//logs/x.log, is tenantfiles.ErrNotATenantKey: a file meant for a
// tenant's sealed folder is never kept plain for want of its tenant.
func isSealed(key string) (bool, error) {
	if err := tenantfiles.CheckKey(key); err != nil {
		return false, err
	}
	return tenantfiles.Sealed(key), nil
}

// NewStore returns the Store that seals into inner with keys.
func NewStore(inner Inner, keys *Keys) *Store {
	return &Store{inner: inner, keys: keys}
}

// Get implements objectstore.Reader: the plaintext of the object at ref,
// objectstore.ErrTooLarge when it is over maxBytes. An unusable maxBytes (not
// positive, or math.MaxInt64) is refused before any read, as the client
// refuses it.
func (s *Store) Get(ctx context.Context, ref objectstore.Ref, maxBytes int64) ([]byte, error) {
	sealed, err := isSealed(ref.Key)
	if err != nil {
		return nil, err
	}
	if !sealed {
		return s.inner.Get(ctx, ref, maxBytes)
	}
	if maxBytes <= 0 || maxBytes == math.MaxInt64 {
		return nil, fmt.Errorf("objectstore: read limit %d is not usable", maxBytes)
	}
	limit := int64(math.MaxInt64 - 1)
	if maxBytes < (math.MaxInt64-1)/2 {
		limit = SealedSize(maxBytes)
	}
	raw, err := s.inner.Get(ctx, ref, limit)
	if err != nil {
		return nil, err
	}
	r, err := s.keys.NewReader(bytes.NewReader(raw), ref.Key)
	if err != nil {
		return nil, err
	}
	plain, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	if int64(len(plain)) > maxBytes {
		return nil, fmt.Errorf("%w: %s is %d bytes, over the %d-byte limit", objectstore.ErrTooLarge, ref, len(plain), maxBytes)
	}
	return plain, nil
}

// Put implements objectstore.Writer: it stores body, sealed in a sealed
// folder, its write options (the metadata) as they are.
func (s *Store) Put(ctx context.Context, ref objectstore.Ref, body []byte, contentType string, opts ...objectstore.WriteOption) error {
	sealed, err := isSealed(ref.Key)
	if err != nil {
		return err
	}
	if !sealed {
		return s.inner.Put(ctx, ref, body, contentType, opts...)
	}
	var buf bytes.Buffer
	buf.Grow(int(SealedSize(int64(len(body)))))
	w, err := s.keys.NewWriter(&buf, ref.Key)
	if err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return s.inner.Put(ctx, ref, buf.Bytes(), contentType, opts...)
}

// GetStream implements objectstore.StreamReader: a reader of the object's
// plaintext, which, in a sealed folder, fails with ErrUnreadable at the first
// segment that does not open; Close closes the object's stream.
func (s *Store) GetStream(ctx context.Context, ref objectstore.Ref) (io.ReadCloser, error) {
	sealed, err := isSealed(ref.Key)
	if err != nil {
		return nil, err
	}
	if !sealed {
		return s.inner.GetStream(ctx, ref)
	}
	body, err := s.inner.GetStream(ctx, ref)
	if err != nil {
		return nil, err
	}
	r, err := s.keys.NewReader(body, ref.Key)
	if err != nil {
		_ = body.Close()
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{r, body}, nil
}

// OpenWriter implements objectstore.StreamWriter: in a sealed folder what is
// written is sealed as it goes, and Close writes the last segment and
// completes the object.
func (s *Store) OpenWriter(ctx context.Context, ref objectstore.Ref, contentType string, opts ...objectstore.WriteOption) (objectstore.ObjectWriter, error) {
	sealed, err := isSealed(ref.Key)
	if err != nil {
		return nil, err
	}
	if !sealed {
		return s.inner.OpenWriter(ctx, ref, contentType, opts...)
	}
	object, err := s.inner.OpenWriter(ctx, ref, contentType, opts...)
	if err != nil {
		return nil, err
	}
	w, err := s.keys.NewWriter(object, ref.Key)
	if err != nil {
		_ = object.Abort()
		return nil, err
	}
	return &sealingWriter{sealing: w, object: object}, nil
}

// sealingWriter seals into an object being uploaded.
type sealingWriter struct {
	sealing io.WriteCloser
	object  objectstore.ObjectWriter
	done    bool
}

func (w *sealingWriter) Write(p []byte) (int, error) {
	if w.done {
		return 0, objectstore.ErrWriterClosed
	}
	return w.sealing.Write(p)
}

// Close writes the last segment and completes the object; an object whose
// last segment cannot be written is discarded.
func (w *sealingWriter) Close() error {
	if w.done {
		return objectstore.ErrWriterClosed
	}
	w.done = true
	if err := w.sealing.Close(); err != nil {
		return errors.Join(err, w.object.Abort())
	}
	return w.object.Close()
}

// Abort discards the object; after a Close it does nothing.
func (w *sealingWriter) Abort() error {
	w.done = true
	return w.object.Abort()
}

// Stat implements objectstore.Stater: the object's version and metadata, and
// its plaintext size.
func (s *Store) Stat(ctx context.Context, ref objectstore.Ref) (objectstore.Version, error) {
	sealed, err := isSealed(ref.Key)
	if err != nil {
		return objectstore.Version{}, err
	}
	if !sealed {
		return s.inner.Stat(ctx, ref)
	}
	v, err := s.inner.Stat(ctx, ref)
	if err != nil {
		return objectstore.Version{}, err
	}
	size, err := PlainSize(v.Size)
	if err != nil {
		return objectstore.Version{}, fmt.Errorf("%s: %w", ref, err)
	}
	v.Size = size
	return v, nil
}

// Delete implements objectstore.Deleter: an object is deleted with no key.
func (s *Store) Delete(ctx context.Context, ref objectstore.Ref) error {
	return s.inner.Delete(ctx, ref)
}

// DeletePrefix implements objectstore.PrefixDeleter: objects are deleted
// with no key.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	return s.inner.DeletePrefix(ctx, prefix)
}
