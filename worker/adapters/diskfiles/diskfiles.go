// Package diskfiles keeps the worker's files on its own disk: the copies of
// the inputs that never change (Cache), within a size limit, and the outputs
// a stage-out step handed to the worker until it hands them on (Spool). A
// file is written beside its place and renamed into it once whole, so a
// reader never sees half a file, and one already open keeps reading the copy
// it opened while a newer copy replaces it.
package diskfiles

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/carolsimone/continuo/worker/service/ports"
)

// Cache implements ports.FileCache in one folder. It writes one copy at a
// time, whole beside the copies before they make room for it, so the folder
// holds at most twice its limit. It forgets what it kept when the worker
// starts again: NewCache empties the folder.
type Cache struct {
	dir   string
	limit int64
	now   func() time.Time

	// writing lets one copy be written at a time, so the folder holds at
	// most the limit and the one copy being written.
	writing sync.Mutex

	mu    sync.Mutex
	kept  map[string]*copyOf
	total int64
}

// copyOf is one kept copy.
type copyOf struct {
	path     string
	version  string
	size     int64
	lastUsed time.Time
}

var _ ports.FileCache = (*Cache)(nil)

// NewCache returns a Cache in dir, emptied, that keeps at most limit bytes.
func NewCache(dir string, limit int64) (*Cache, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, fmt.Errorf("empty the file cache %s: %w", dir, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("make the file cache %s: %w", dir, err)
	}
	return &Cache{dir: dir, limit: limit, now: time.Now, kept: map[string]*copyOf{}}, nil
}

// Open implements ports.FileCache.
func (c *Cache) Open(key string) (io.ReadCloser, string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k, ok := c.kept[key]
	if !ok {
		return nil, "", false, nil
	}
	f, err := os.Open(k.path)
	if errors.Is(err, os.ErrNotExist) {
		delete(c.kept, key)
		c.total -= k.size
		return nil, "", false, nil
	}
	if err != nil {
		return nil, "", false, fmt.Errorf("open the kept copy of %s: %w", key, err)
	}
	k.lastUsed = c.now()
	return f, k.version, true, nil
}

// Keep implements ports.FileCache.
func (c *Cache) Keep(key, version string, body io.Reader) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	name := hashOf(key) + "-" + hashOf(version)
	tmp, err := os.CreateTemp(c.dir, ".keep-*")
	if err != nil {
		return fmt.Errorf("keep a copy of %s: %w", key, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	n, err := io.Copy(tmp, io.LimitReader(body, c.limit+1))
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	switch {
	case err != nil:
		return fmt.Errorf("keep a copy of %s: %w", key, err)
	case n > c.limit:
		return fmt.Errorf("%w: %s is larger than %d bytes", ports.ErrTooLargeToKeep, key, c.limit)
	}
	path := filepath.Join(c.dir, name)
	c.mu.Lock()
	defer c.mu.Unlock()
	// The earlier copy under key goes first, from the index whether or not
	// its file could be removed (a reader that opened it keeps reading it),
	// then room is made for the new one, so the copies never take more than
	// the limit once it is in place.
	_ = c.forget(key)
	c.makeRoom(n)
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("keep a copy of %s: %w", key, err)
	}
	c.kept[key] = &copyOf{path: path, version: version, size: n, lastUsed: c.now()}
	c.total += n
	return nil
}

// Drop implements ports.FileCache.
func (c *Cache) Drop(key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.forget(key)
}

// forget removes the copy kept under key; the caller holds c.mu.
func (c *Cache) forget(key string) error {
	k, ok := c.kept[key]
	if !ok {
		return nil
	}
	delete(c.kept, key)
	c.total -= k.size
	if err := os.Remove(k.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("drop the kept copy of %s: %w", key, err)
	}
	return nil
}

// makeRoom drops the copies used longest ago until n more bytes fit the
// limit beside them; the caller holds c.mu.
func (c *Cache) makeRoom(n int64) {
	for c.total+n > c.limit {
		oldest := ""
		for key, k := range c.kept {
			if oldest == "" || k.lastUsed.Before(c.kept[oldest].lastUsed) {
				oldest = key
			}
		}
		if oldest == "" {
			return
		}
		_ = c.forget(oldest)
	}
}

func hashOf(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:16])
}

// Spool implements ports.OutputSpool in one folder, a folder per attempt.
// What it holds outlives a restart of the worker's container, so the outputs
// of an attempt that ended meanwhile are still handed on; the worker
// releases them once the attempt's exit record is sealed, and at start-up
// those of attempts whose Job is gone.
type Spool struct {
	dir string
}

var _ ports.OutputSpool = (*Spool)(nil)

// NewSpool returns a Spool in dir, keeping what dir holds.
func NewSpool(dir string) (*Spool, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("make the output spool %s: %w", dir, err)
	}
	return &Spool{dir: dir}, nil
}

// place returns where the output file of attempt is held; a name that is no
// plain file name is refused.
func (s *Spool) place(attempt, file string) (string, error) {
	for _, part := range []string{attempt, file} {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, `/\`+"\x00") {
			return "", fmt.Errorf("%q is no plain file name", part)
		}
	}
	return filepath.Join(s.dir, attempt, file), nil
}

// Hold implements ports.OutputSpool.
func (s *Spool) Hold(attempt, file string, body io.Reader, limit int64) error {
	path, err := s.place(attempt, file)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("hold output %s of attempt %s: %w", file, attempt, err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".hold-*")
	if err != nil {
		return fmt.Errorf("hold output %s of attempt %s: %w", file, attempt, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	n, err := io.Copy(tmp, io.LimitReader(body, limit+1))
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	switch {
	case err != nil:
		return fmt.Errorf("hold output %s of attempt %s: %w", file, attempt, err)
	case n > limit:
		return fmt.Errorf("%w: output %s of attempt %s is larger than %d bytes", ports.ErrTooLarge, file, attempt, limit)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return fmt.Errorf("hold output %s of attempt %s: %w", file, attempt, err)
	}
	return nil
}

// Open implements ports.OutputSpool.
func (s *Spool) Open(attempt, file string) (io.ReadCloser, bool, error) {
	path, err := s.place(attempt, file)
	if err != nil {
		return nil, false, err
	}
	f, err := os.Open(path) //nolint:gosec // G304: a path under the spool's own folder, of plain names.
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, false, nil
	case err != nil:
		return nil, false, fmt.Errorf("open output %s of attempt %s: %w", file, attempt, err)
	}
	return f, true, nil
}

// Attempts implements ports.OutputSpool.
func (s *Spool) Attempts() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, fmt.Errorf("list the output spool %s: %w", s.dir, err)
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// Release implements ports.OutputSpool.
func (s *Spool) Release(attempt string) error {
	path, err := s.place(attempt, "x")
	if err != nil {
		return err
	}
	return os.RemoveAll(filepath.Dir(path))
}
