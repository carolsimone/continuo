// Package workerfiles serves a worker the files its Jobs read and write. A
// Run's recipe names each file by an id; the Run intent keeps where
// execution-controller keeps it (workerconn.FilePlace), so only
// execution-controller knows that. A worker may read an input, and write an
// output, only of the Run intents written for it, and only the files their
// recipes name in that direction.
package workerfiles

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"

	"github.com/carolsimone/continuo/execution-controller/domain/workerconn"
	"github.com/carolsimone/continuo/execution-controller/service/ports"
	"github.com/carolsimone/continuo/execution-controller/service/uow"
	"github.com/google/uuid"
)

// Deps are the service's collaborators.
type Deps struct {
	NewUoW func() uow.UnitOfWork
	Store  ports.FileStore
	Logger *slog.Logger
}

// Service serves the workers' files; see the package documentation.
type Service struct {
	deps Deps
}

// New returns the Service.
func New(deps Deps) *Service { return &Service{deps: deps} }

// Opened is the answer to Open. Refused says why the worker may not read the
// file; Absent that no file is stored for it; Unchanged that the stored file
// is still the version the worker keeps. With none of them set, Body reads the
// file, Size bytes of it, at Version. Stamp is the stamp the worker made of
// the stored file, kept beside it, set with Version (Unchanged included);
// empty for a file no worker stamped.
type Opened struct {
	Refused   string
	Absent    bool
	Unchanged bool
	Version   string
	Size      uint64
	Stamp     string
	Body      io.ReadCloser
}

// Open opens the input file of the attempt for worker, unless the worker's
// copy is current: have names the version the worker keeps, empty when it
// keeps none. A file that does not open with its tenant's key
// (ports.ErrFileUnreadable), told by its size or its first bytes, is refused,
// since trying again cannot pass; a later part of it that does not open fails
// Body's read with that error. An error is a store or a database that failed,
// or a file stored again while it was opened, which the worker tries again;
// the caller closes Body.
func (s *Service) Open(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, file, have string) (Opened, error) {
	place, refused, err := s.place(ctx, worker, attempt, file, false)
	if err != nil || refused != "" {
		return Opened{Refused: refused}, err
	}
	version, stored, stamp, err := s.deps.Store.Version(ctx, place.Location)
	switch {
	case errors.Is(err, ports.ErrFileNotStored):
		return Opened{Absent: true}, nil
	case errors.Is(err, ports.ErrFileLocationInvalid):
		return Opened{Refused: invalidPlace(file, attempt, err)}, nil
	case errors.Is(err, ports.ErrFileUnreadable):
		return Opened{Refused: unreadable(file, attempt, err)}, nil
	case err != nil:
		return Opened{}, fmt.Errorf("read the version of input %s of attempt %s: %w", file, attempt, err)
	case stored < 0:
		return Opened{}, fmt.Errorf("input %s of attempt %s: the store reports a size of %d bytes", file, attempt, stored)
	}
	size := uint64(stored)
	if have != "" && have == version {
		return Opened{Unchanged: true, Version: version, Size: size, Stamp: stamp}, nil
	}
	body, err := s.deps.Store.Open(ctx, place.Location)
	switch {
	case errors.Is(err, ports.ErrFileNotStored):
		return Opened{Absent: true}, nil
	case err != nil:
		return Opened{}, fmt.Errorf("open input %s of attempt %s: %w", file, attempt, err)
	}
	// A file stored again between reading its version and opening it would
	// reach the worker under the older version, or beside the older stamp,
	// which the worker would then keep as current: such a request fails, and
	// the worker asks again.
	again, _, stampAgain, err := s.deps.Store.Version(ctx, place.Location)
	switch {
	case err != nil:
		_ = body.Close()
		return Opened{}, fmt.Errorf("read the version of input %s of attempt %s again: %w", file, attempt, err)
	case again != version || stampAgain != stamp:
		_ = body.Close()
		return Opened{}, fmt.Errorf("input %s of attempt %s was stored again while it was opened (version %s with stamp %q, then %s with stamp %q)",
			file, attempt, version, stamp, again, stampAgain)
	}
	// The first read opens the file's first part, so a file that does not
	// open with its tenant's key is refused before the worker is told its
	// size.
	first := bufio.NewReader(body)
	if _, err := first.Peek(1); errors.Is(err, ports.ErrFileUnreadable) {
		_ = body.Close()
		return Opened{Refused: unreadable(file, attempt, err)}, nil
	}
	return Opened{Version: version, Size: size, Stamp: stamp, Body: readCloser{Reader: first, Closer: body}}, nil
}

// readCloser reads from Reader and closes Closer.
type readCloser struct {
	io.Reader
	io.Closer
}

// Store stores everything body holds as the output file of the attempt for
// worker, with the stamps the worker made of it beside it (by member; the
// empty member names the whole file), and returns where it went, or why the
// worker may not write it. An output kept in a folder
// (workerconn.FilePlace.Folder) is a tar archive whose members are stored
// each as a file of its own in that folder, each beside its own stamp; an
// archive that cannot be kept so is refused. An error is a store, a database
// or a body that failed, which the worker tries again. body reaches the store
// as it is, never wrapped, so a ports.PacedReader keeps pacing each member
// before it takes its share of the store's memory.
func (s *Service) Store(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, file string, body io.Reader,
	stamps map[string]string) (location, refused string, err error) {
	place, refused, err := s.place(ctx, worker, attempt, file, true)
	if err != nil || refused != "" {
		return "", refused, err
	}
	if place.Folder {
		stored, err := s.deps.Store.WriteFolder(ctx, worker.TenantID, place.Location, body, stamps)
		switch {
		case errors.Is(err, ports.ErrFileArchiveInvalid):
			return "", fmt.Sprintf("output %s of attempt %s is no archive execution-controller can keep member by member: %v", file, attempt, err), nil
		case errors.Is(err, ports.ErrFileLocationInvalid):
			return "", invalidPlace(file, attempt, err), nil
		case err != nil:
			return "", "", fmt.Errorf("store output %s of attempt %s: %w", file, attempt, err)
		}
		s.deps.Logger.Info("Stored the worker's archive member by member", "attempt", attempt, "file", file,
			"location", place.Location, "members", stored)
		return place.Location, "", nil
	}
	if err := s.deps.Store.Write(ctx, place.Location, body, stamps[""]); err != nil {
		if errors.Is(err, ports.ErrFileLocationInvalid) {
			return "", invalidPlace(file, attempt, err), nil
		}
		return "", "", fmt.Errorf("store output %s of attempt %s: %w", file, attempt, err)
	}
	return place.Location, "", nil
}

// unreadable is the refusal of a file that does not open with its tenant's
// key, which trying again cannot fix.
func unreadable(file string, attempt uuid.UUID, err error) string {
	return fmt.Sprintf("file %q of attempt %s does not open with its tenant's key: %v", file, attempt, err)
}

// invalidPlace is the refusal of a file whose place names no object, which
// trying again cannot fix.
func invalidPlace(file string, attempt uuid.UUID, err error) string {
	return fmt.Sprintf("the place execution-controller keeps for file %q of attempt %s names no object: %v", file, attempt, err)
}

// place returns where execution-controller keeps the file of the id that the
// recipe of the attempt's Run intent for worker names in the direction
// output, or why the worker may not move it.
func (s *Service) place(ctx context.Context, worker workerconn.Identity, attempt uuid.UUID, file string, output bool) (workerconn.FilePlace, string, error) {
	u := s.deps.NewUoW()
	if err := u.Begin(ctx); err != nil {
		return workerconn.FilePlace{}, "", err
	}
	defer func() { _ = u.Rollback() }()
	place, found, err := u.WorkerIntentsRepo().RunFile(ctx, worker, attempt, file)
	switch {
	case err != nil:
		return workerconn.FilePlace{}, "", err
	case !found:
		return workerconn.FilePlace{}, fmt.Sprintf("the recipe of attempt %s for worker %s names no file %q", attempt, worker.WorkerID, file), nil
	case place.Output != output:
		kind := map[bool]string{true: "an output", false: "an input"}
		return workerconn.FilePlace{}, fmt.Sprintf("file %q of attempt %s is %s, not %s", file, attempt, kind[place.Output], kind[output]), nil
	}
	return place, "", nil
}
