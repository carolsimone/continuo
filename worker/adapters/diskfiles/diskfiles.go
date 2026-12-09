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

// Cache implements ports.FileCache in one folder. Before it writes a copy it
// reserves the copy's size within its limit, dropping the copies used
// longest ago, so the copies it keeps and the ones being written never take
// more than the limit, while copies of different keys are written side by
// side. It forgets what it kept when the worker starts again: NewCache
// empties the folder.
type Cache struct {
	dir   string
	limit int64
	now   func() time.Time

	mu   sync.Mutex
	kept map[string]*copyOf
	// total is what the kept copies take, and reserved what the copies being
	// written will take.
	total    int64
	reserved int64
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

// Keep implements ports.FileCache. Once room for size bytes can be
// reserved, the earlier copy under key goes, from the index whether or not
// its file could be removed (a reader that opened it keeps reading it); a
// copy refused with ErrNoRoomNow leaves it in place, and a body that holds
// another number of bytes keeps nothing.
func (c *Cache) Keep(key, version string, size int64, body io.Reader) error {
	if size > c.limit {
		return fmt.Errorf("%w: %s is %d bytes, more than %d", ports.ErrTooLargeToKeep, key, size, c.limit)
	}
	c.mu.Lock()
	if c.reserved+size > c.limit {
		// No kept copy could make room: they stay.
		c.mu.Unlock()
		return fmt.Errorf("%w: %d bytes of copies are being written", ports.ErrNoRoomNow, c.reserved)
	}
	_ = c.forget(key)
	c.makeRoom(size)
	c.reserved += size
	c.mu.Unlock()
	path, err := c.write(key, version, size, body)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reserved -= size
	if err != nil {
		return err
	}
	// A copy of key another Keep made meanwhile gives way to this one; one
	// at this very place is the same file, which stays.
	if old, ok := c.kept[key]; ok && old.path == path {
		delete(c.kept, key)
		c.total -= old.size
	} else {
		_ = c.forget(key)
	}
	c.kept[key] = &copyOf{path: path, version: version, size: size, lastUsed: c.now()}
	c.total += size
	return nil
}

// write writes body, which must hold size bytes, beside its place and
// renames it into place once whole, returning the place.
func (c *Cache) write(key, version string, size int64, body io.Reader) (string, error) {
	tmp, err := os.CreateTemp(c.dir, ".keep-*")
	if err != nil {
		return "", fmt.Errorf("keep a copy of %s: %w", key, err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	n, err := io.Copy(tmp, io.LimitReader(body, size+1))
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	switch {
	case err != nil:
		return "", fmt.Errorf("keep a copy of %s: %w", key, err)
	case n != size:
		return "", fmt.Errorf("keep a copy of %s: it holds %d bytes, not the %d it was said to", key, n, size)
	}
	path := filepath.Join(c.dir, hashOf(key)+"-"+hashOf(version))
	if err := os.Rename(tmp.Name(), path); err != nil {
		return "", fmt.Errorf("keep a copy of %s: %w", key, err)
	}
	return path, nil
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
// limit beside the kept copies and the ones being written, which the caller
// has checked leave room for n; the caller holds c.mu.
func (c *Cache) makeRoom(n int64) {
	for c.total+c.reserved+n > c.limit {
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
