package s3

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/pkg/objectstore"
)

// FileObjects is the object store roles FileStore uses.
type FileObjects interface {
	objectstore.Stater
	objectstore.StreamReader
	objectstore.StreamWriter
}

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
