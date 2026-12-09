package ports

import (
	"context"
	"errors"
	"io"
)

// FileStore reads and writes the files the workers' Jobs read and write,
// each at the location a Run intent keeps for it (an object-storage URI).
type FileStore interface {
	// Version returns the version of the file at location, which changes
	// whenever the file does, and its size; a file that is not stored is
	// ErrFileNotStored.
	Version(ctx context.Context, location string) (version string, size int64, err error)
	// Open reads the file at location; a file that is not stored is
	// ErrFileNotStored. The caller closes it.
	Open(ctx context.Context, location string) (io.ReadCloser, error)
	// Write stores everything body holds as the file at location, never
	// holding it whole, replacing any file there. Nothing is stored when body
	// fails.
	Write(ctx context.Context, location string, body io.Reader) error
}

// ErrFileNotStored is the error, wrapped, of a file no object is stored for.
var ErrFileNotStored = errors.New("no file is stored at the location")

// ErrFileLocationInvalid is the error, wrapped, of a location that names no
// object: trying again cannot pass.
var ErrFileLocationInvalid = errors.New("the location names no object")
