// Package diskspool keeps, on the worker's own disk, the copy of a log the
// customer's bucket could not take (ports.LogSpool). A copy is written as
// <key>.partial under the spool's folder and renamed to <key> once complete,
// so a worker that stopped while it wrote one leaves only a .partial file,
// which Complete removes.
package diskspool

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// partial is the suffix of a copy that is still written.
const partial = ".partial"

// Spool implements ports.LogSpool in one folder.
type Spool struct {
	dir string
}

var _ ports.LogSpool = (*Spool)(nil)

// New returns a Spool in dir, which it creates when it is missing.
func New(dir string) (*Spool, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create the log spool folder %s: %w", dir, err)
	}
	return &Spool{dir: dir}, nil
}

// pathOf is the file of key, which must be a relative path with no "..".
func (s *Spool) pathOf(key string) (string, error) {
	clean := path.Clean(key)
	if key == "" || clean != key || path.IsAbs(key) || clean == ".." || strings.HasPrefix(clean, "../") || strings.HasSuffix(key, partial) {
		return "", fmt.Errorf("%q is no key of a log", key)
	}
	return filepath.Join(s.dir, filepath.FromSlash(key)), nil
}

// Create implements ports.LogSpool.
func (s *Spool) Create(key string) (ports.SpoolFile, error) {
	p, err := s.pathOf(key)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return nil, fmt.Errorf("create the folder of the disk copy of %s: %w", key, err)
	}
	f, err := os.OpenFile(p+partial, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // G304: a path under the spool's own folder, checked by pathOf.
	if err != nil {
		return nil, fmt.Errorf("create the disk copy of %s: %w", key, err)
	}
	return &file{f: f, path: p}, nil
}

// Open implements ports.LogSpool.
func (s *Spool) Open(key string) (io.ReadCloser, error) {
	p, err := s.pathOf(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(p) //nolint:gosec // G304: a path under the spool's own folder, checked by pathOf.
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("open the disk copy of %s: %w", key, ports.ErrLogNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("open the disk copy of %s: %w", key, err)
	}
	return f, nil
}

// Remove implements ports.LogSpool.
func (s *Spool) Remove(key string) error {
	p, err := s.pathOf(key)
	if err != nil {
		return err
	}
	for _, f := range []string{p, p + partial} {
		if err := os.Remove(f); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("remove the disk copy of %s: %w", key, err)
		}
	}
	return nil
}

// Complete implements ports.LogSpool. It walks the folder through an
// os.Root, so a link in it cannot lead the removal of a .partial file out of
// the folder.
func (s *Spool) Complete() ([]string, error) {
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, fmt.Errorf("open the log spool folder %s: %w", s.dir, err)
	}
	defer func() { _ = root.Close() }()
	var keys []string
	err = fs.WalkDir(root.FS(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if strings.HasSuffix(p, partial) {
			return root.Remove(p)
		}
		keys = append(keys, p)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list the disk copies of logs in %s: %w", s.dir, err)
	}
	slices.Sort(keys)
	return keys, nil
}

// file is one copy being written.
type file struct {
	f    *os.File
	path string
}

func (w *file) Write(p []byte) (int, error) { return w.f.Write(p) }

func (w *file) Complete() error {
	if err := w.f.Close(); err != nil {
		_ = os.Remove(w.path + partial)
		return fmt.Errorf("close the disk copy %s: %w", w.path, err)
	}
	if err := os.Rename(w.path+partial, w.path); err != nil {
		return fmt.Errorf("keep the disk copy %s: %w", w.path, err)
	}
	return nil
}

func (w *file) Discard() error {
	_ = w.f.Close()
	if err := os.Remove(w.path + partial); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("discard the disk copy %s: %w", w.path, err)
	}
	return nil
}
