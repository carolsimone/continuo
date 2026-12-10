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
	// WriteFolder stores each member of archive, a tar archive of regular
	// files, as a file of its own in the folder location names (a location
	// that ends in /), under the member's name, replacing any file there, and
	// returns how many it stored. A member that is no regular file, whose name
	// is no plain file name or that is too large, an archive that cannot be
	// read as one, one whose end markers do not follow its last member, and
	// data other than zero padding after them are ErrFileArchiveInvalid; the
	// members stored before it stay. An archive whose reading fails returns
	// that error, wrapped, which trying again can pass.
	WriteFolder(ctx context.Context, location string, archive io.Reader) (int, error)
}

// ErrFileNotStored is the error, wrapped, of a file no object is stored for.
var ErrFileNotStored = errors.New("no file is stored at the location")

// ErrFileLocationInvalid is the error, wrapped, of a location that names no
// object: trying again cannot pass.
var ErrFileLocationInvalid = errors.New("the location names no object")

// ErrFileArchiveInvalid is the error, wrapped, of an archive WriteFolder
// cannot keep member by member: trying again cannot pass.
var ErrFileArchiveInvalid = errors.New("the archive is no tar archive of plain files")
