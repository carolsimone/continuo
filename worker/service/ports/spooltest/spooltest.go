// Package spooltest holds the contract of ports.LogSpool, which the adapter of
// the worker's file folder keeps (adapters/diskspool), and Fake, a folder in
// memory, which keeps it too.
package spooltest

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// RunContract holds the spool newSpool builds, empty, to the behaviour every
// ports.LogSpool shares: a copy opens only once complete, a discarded copy
// leaves nothing, Complete lists the complete copies and removes the
// incomplete ones, a new copy replaces the old one, and Remove deletes a
// complete copy, a missing one being no error, and leaves a new copy of the
// key that is still written.
func RunContract(t *testing.T, newSpool func(t *testing.T) ports.LogSpool) {
	t.Run("a copy opens once complete", func(t *testing.T) {
		s := newSpool(t)
		f, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		_, err = f.Write([]byte("line 1\nline 2"))
		require.NoError(t, err)
		_, err = s.Open("job-1/a-1/dbt-job.log")
		assert.ErrorIs(t, err, ports.ErrLogNotFound, "an incomplete copy does not open")
		require.NoError(t, f.Complete())
		assert.Equal(t, "line 1\nline 2", read(t, s, "job-1/a-1/dbt-job.log"))
	})
	t.Run("a discarded copy leaves nothing", func(t *testing.T) {
		s := newSpool(t)
		f, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		_, err = f.Write([]byte("half"))
		require.NoError(t, err)
		require.NoError(t, f.Discard())
		keys, err := s.Complete()
		require.NoError(t, err)
		assert.Empty(t, keys)
		_, err = s.Open("job-1/a-1/dbt-job.log")
		assert.ErrorIs(t, err, ports.ErrLogNotFound)
	})
	t.Run("Complete lists the complete copies and removes the incomplete ones", func(t *testing.T) {
		s := newSpool(t)
		done, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		require.NoError(t, done.Complete())
		half, err := s.Create("job-2/a-2/dbt-job.log")
		require.NoError(t, err)
		_, err = half.Write([]byte("half"))
		require.NoError(t, err)
		keys, err := s.Complete()
		require.NoError(t, err)
		assert.Equal(t, []string{"job-1/a-1/dbt-job.log"}, keys)
		again, err := s.Create("job-2/a-2/dbt-job.log")
		require.NoError(t, err, "the incomplete copy's key takes a new copy")
		require.NoError(t, again.Complete())
	})
	t.Run("a new copy replaces the old one", func(t *testing.T) {
		s := newSpool(t)
		for _, text := range []string{"first", "second"} {
			f, err := s.Create("job-1/a-1/dbt-job.log")
			require.NoError(t, err)
			_, err = f.Write([]byte(text))
			require.NoError(t, err)
			require.NoError(t, f.Complete())
		}
		assert.Equal(t, "second", read(t, s, "job-1/a-1/dbt-job.log"))
	})
	t.Run("Remove deletes a copy, and a missing one is no error", func(t *testing.T) {
		s := newSpool(t)
		f, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		require.NoError(t, f.Complete())
		require.NoError(t, s.Remove("job-1/a-1/dbt-job.log"))
		_, err = s.Open("job-1/a-1/dbt-job.log")
		assert.ErrorIs(t, err, ports.ErrLogNotFound)
		assert.NoError(t, s.Remove("job-1/a-1/dbt-job.log"))
	})
	t.Run("Remove leaves a new copy of the key that is still written", func(t *testing.T) {
		s := newSpool(t)
		old, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		_, err = old.Write([]byte("old"))
		require.NoError(t, err)
		require.NoError(t, old.Complete())
		writing, err := s.Create("job-1/a-1/dbt-job.log")
		require.NoError(t, err)
		_, err = writing.Write([]byte("new "))
		require.NoError(t, err)
		require.NoError(t, s.Remove("job-1/a-1/dbt-job.log"))
		_, err = writing.Write([]byte("copy"))
		require.NoError(t, err)
		require.NoError(t, writing.Complete())
		assert.Equal(t, "new copy", read(t, s, "job-1/a-1/dbt-job.log"))
	})
}

func read(t *testing.T, s ports.LogSpool, key string) string {
	t.Helper()
	r, err := s.Open(key)
	require.NoError(t, err)
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	require.NoError(t, err)
	return string(data)
}

// Fake is a folder of logs of the worker's file folder, in memory. Break
// makes it refuse every copy, as a full disk does, until Mend; the test of
// the real disk may run as root, which no folder's permissions stop, so only
// the fake shows it.
type Fake struct {
	mu       sync.Mutex
	complete map[string][]byte
	partial  map[string]*fakeFile
	broken   error
}

// Break makes every Create, every write and every Complete of a copy fail
// with err; a copy whose Complete failed is not complete, and Discard deletes
// what is left of it.
func (f *Fake) Break(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.broken = err
}

// Mend undoes Break.
func (f *Fake) Mend() { f.Break(nil) }

var _ ports.LogSpool = (*Fake)(nil)

// NewFake returns an empty Fake.
func NewFake() *Fake { return &Fake{complete: map[string][]byte{}, partial: map[string]*fakeFile{}} }

// Holds reports whether the disk holds a copy of key, complete or not.
func (f *Fake) Holds(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, done := f.complete[key]
	_, half := f.partial[key]
	return done || half
}

// Create implements ports.LogSpool.
func (f *Fake) Create(key string) (ports.SpoolFile, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken != nil {
		return nil, f.broken
	}
	file := &fakeFile{f: f, key: key}
	f.partial[key] = file
	return file, nil
}

// Open implements ports.LogSpool.
func (f *Fake) Open(key string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.complete[key]
	if !ok {
		return nil, fmt.Errorf("open the copy of %s: %w", key, ports.ErrLogNotFound)
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// Remove implements ports.LogSpool.
func (f *Fake) Remove(key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.complete, key)
	return nil
}

// Complete implements ports.LogSpool.
func (f *Fake) Complete() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.partial)
	keys := make([]string, 0, len(f.complete))
	for k := range f.complete {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys, nil
}

type fakeFile struct {
	f   *Fake
	key string
	buf bytes.Buffer
}

func (w *fakeFile) Write(p []byte) (int, error) {
	w.f.mu.Lock()
	defer w.f.mu.Unlock()
	if w.f.partial[w.key] != w {
		return 0, errors.New("the copy is no longer written")
	}
	if w.f.broken != nil {
		return 0, w.f.broken
	}
	return w.buf.Write(p)
}

func (w *fakeFile) Complete() error {
	w.f.mu.Lock()
	defer w.f.mu.Unlock()
	if w.f.partial[w.key] != w {
		return errors.New("the copy is no longer written")
	}
	if w.f.broken != nil {
		return w.f.broken
	}
	delete(w.f.partial, w.key)
	w.f.complete[w.key] = bytes.Clone(w.buf.Bytes())
	return nil
}

func (w *fakeFile) Discard() error {
	w.f.mu.Lock()
	defer w.f.mu.Unlock()
	if w.f.partial[w.key] == w {
		delete(w.f.partial, w.key)
	}
	return nil
}
