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
	// whenever the file does, its size, and the stamp the worker made of it,
	// kept beside it (empty for a file stored with none); a file that is not
	// stored is ErrFileNotStored.
	Version(ctx context.Context, location string) (version string, size int64, stamp string, err error)
	// Open reads the file at location; a file that is not stored is
	// ErrFileNotStored. The caller closes it.
	Open(ctx context.Context, location string) (io.ReadCloser, error)
	// Write stores everything body holds as the file at location, with the
	// stamp the worker made of it beside it (none when stamp is empty), never
	// holding it whole, replacing any file there and its stamp. Nothing is
	// stored when body fails.
	Write(ctx context.Context, location string, body io.Reader, stamp string) error
	// WriteFolder stores each member of archive, a tar archive of regular
	// files, as a file of its own in the folder location names (a location that
	// ends in /), under the member's name, with the stamp stamps names for that
	// member beside it (none for a member it names none for), replacing any
	// file there, and returns how many it stored. A member that is no regular
	// file, whose name is no plain file name or that is too large, an archive
	// that cannot be read as one, one whose end markers do not follow its last
	// member, and data other than zero padding after them are
	// ErrFileArchiveInvalid; the members stored before it stay. An archive
	// whose reading fails returns that error, wrapped, which trying again can
	// pass. tenant is the tenant whose worker delivered the archive: the
	// members of the archives being stored share the memory they are held in,
	// the tenant holding the least of it served first. When archive is a
	// PacedReader, each member's bytes are let move before the member takes
	// its share of that memory, so a tenant that waits for its quota holds
	// none of it.
	WriteFolder(ctx context.Context, tenant, location string, archive io.Reader, stamps map[string]string) (int, error)
}

// PacedReader is a reader whose bytes move at a pace, such as a delivery
// over its tenant's file rate: PayAhead waits until the next n bytes may move,
// or until ctx ends, so that reading them after does not wait.
type PacedReader interface {
	io.Reader
	PayAhead(ctx context.Context, n int64) error
}

// ErrFileNotStored is the error, wrapped, of a file no object is stored for.
var ErrFileNotStored = errors.New("no file is stored at the location")

// ErrFileLocationInvalid is the error, wrapped, of a location that names no
// object: trying again cannot pass.
var ErrFileLocationInvalid = errors.New("the location names no object")

// ErrFileUnreadable is the error, wrapped, of a stored file that does not
// open with its tenant's key: a file of a tenant's sealed folder whose bytes
// were changed, cut short or sealed with another key. Trying again cannot
// pass. Version returns it for a stored size no sealed file has, and the body
// Open returns fails with it at the first part that does not open.
var ErrFileUnreadable = errors.New("the stored file does not open with its tenant's key")

// ErrFileArchiveInvalid is the error, wrapped, of an archive WriteFolder
// cannot keep member by member: trying again cannot pass.
var ErrFileArchiveInvalid = errors.New("the archive is no tar archive of plain files")
