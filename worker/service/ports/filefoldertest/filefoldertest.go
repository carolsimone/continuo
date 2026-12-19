// Package filefoldertest holds the contract of ports.FileFolder, which the
// adapter that measures the folder on the disk keeps (adapters/foldersize),
// and Fake, a file folder in memory, which keeps it too.
package filefoldertest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/ports"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Folder is a file folder under test: the port that measures it, and the
// ways to put a file in it and take one out, as the worker and a worker that
// stopped do.
type Folder struct {
	ports.FileFolder
	// Write puts a file of size bytes at path, a slash-separated path from
	// the folder's root, such as logs/job-1/a-1/dbt.log, or stray at the
	// root; a file already there is replaced.
	Write func(t *testing.T, path string, size int)
	// Remove deletes the file at path.
	Remove func(t *testing.T, path string)
	// Break makes the folder one that cannot be read.
	Break func(t *testing.T)
}

// slack is how many bytes more than its length a file may take on the disk:
// a disk keeps a file in whole blocks.
const slack = 64 << 10

// RunContract holds the folder open builds to the behaviour every
// ports.FileFolder shares: open gets the files a worker that stopped left
// there, path to size, which the folder holds from the start. A file in one
// of the worker's top-level folders counts in that part, at least its length
// and less than slack more; any other file counts in other; a file removed
// takes away what it added; every part is measured, 0 when it holds
// nothing; a folder that cannot be read fails the measure; and a measure
// whose context ended fails with the context's error.
func RunContract(t *testing.T, open func(t *testing.T, left map[string]int) Folder) {
	t.Run("an empty folder holds nothing in any part", func(t *testing.T) {
		f := open(t, nil)
		got := measure(t, f)
		for _, p := range filefolder.Parts() {
			v, ok := got[p]
			assert.True(t, ok, "part %s is measured", p)
			assert.Zero(t, v, "part %s holds nothing", p)
		}
		assert.Len(t, got, len(filefolder.Parts()), "no part but the worker's")
	})
	t.Run("a file in each top-level folder counts in its part", func(t *testing.T) {
		f := open(t, nil)
		for i, p := range filefolder.Folders() {
			f.Write(t, p+"/job-1/a-1/file", (i+1)*10_000)
		}
		got := measure(t, f)
		for i, p := range filefolder.Folders() {
			within(t, got[p], (i+1)*10_000, p)
		}
		assert.Zero(t, got[filefolder.Other])
	})
	t.Run("a file outside them counts in other", func(t *testing.T) {
		f := open(t, nil)
		f.Write(t, "stray", 30_000)
		f.Write(t, "lost+found/a", 20_000)
		got := measure(t, f)
		within(t, got[filefolder.Other], 50_000, "other")
		for _, p := range filefolder.Folders() {
			assert.Zero(t, got[p], p)
		}
	})
	t.Run("a removed file leaves the count", func(t *testing.T) {
		f := open(t, nil)
		f.Write(t, "logs/job-1/a-1/kept.log", 10_000)
		before := measure(t, f)[filefolder.Logs]
		f.Write(t, "logs/job-1/a-1/gone.log", 100_000)
		within(t, measure(t, f)[filefolder.Logs]-before, 100_000, "the second log")
		f.Remove(t, "logs/job-1/a-1/gone.log")
		assert.Equal(t, before, measure(t, f)[filefolder.Logs], "the removed log no longer counts")
	})
	t.Run("a file that grows counts its new size", func(t *testing.T) {
		f := open(t, nil)
		f.Write(t, "outputs/a-1/target.tar", 10_000)
		within(t, measure(t, f)[filefolder.Outputs], 10_000, "the first size")
		f.Write(t, "outputs/a-1/target.tar", 200_000)
		within(t, measure(t, f)[filefolder.Outputs], 200_000, "the new size")
	})
	t.Run("the files a worker that stopped left count", func(t *testing.T) {
		f := open(t, map[string]int{"failed-logs/job-1/a-1/dbt.log": 40_000, "cache/manifest": 70_000, "left.tmp": 5_000})
		got := measure(t, f)
		within(t, got[filefolder.FailedLogs], 40_000, "failed-logs")
		within(t, got[filefolder.Cache], 70_000, "cache")
		within(t, got[filefolder.Other], 5_000, "other")
	})
	t.Run("a folder that cannot be read fails the measure", func(t *testing.T) {
		f := open(t, map[string]int{"logs/a.log": 10})
		f.Break(t)
		_, err := f.Measure(context.Background())
		assert.Error(t, err)
	})
	t.Run("a measure whose context ended fails with its error", func(t *testing.T) {
		f := open(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := f.Measure(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})
}

func measure(t *testing.T, f Folder) map[string]int64 {
	t.Helper()
	got, err := f.Measure(context.Background())
	require.NoError(t, err)
	return got
}

// within checks that got bytes on the disk hold a file of length bytes.
func within(t *testing.T, got int64, length int, what string) {
	t.Helper()
	assert.GreaterOrEqual(t, got, int64(length), "%s: at least its length", what)
	assert.Less(t, got, int64(length+slack), "%s: less than %d bytes more than its length", what, slack)
}

// Fake is a file folder in memory: each file is its length. Fail makes its
// next measures fail. It holds no permissions, so the rule that leaves out a
// folder outside the worker's parts that it may not read or enter holds for
// the disk adapter alone, which its own tests check.
type Fake struct {
	mu    sync.Mutex
	files map[string]int64
	err   error
}

var _ ports.FileFolder = (*Fake)(nil)

// NewFake returns an empty folder.
func NewFake() *Fake { return &Fake{files: map[string]int64{}} }

// Put puts a file of size bytes at path, replacing any there.
func (f *Fake) Put(path string, size int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[path] = size
}

// Delete deletes the file at path.
func (f *Fake) Delete(path string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.files, path)
}

// Fail makes every measure fail with err from now on; nil makes them work
// again.
func (f *Fake) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// Measure implements ports.FileFolder.
func (f *Fake) Measure(ctx context.Context) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[string]int64, len(filefolder.Parts()))
	for _, p := range filefolder.Parts() {
		out[p] = 0
	}
	for path, size := range f.files {
		part := filefolder.Other
		if top, _, nested := strings.Cut(path, "/"); nested {
			part = filefolder.PartOf(top)
		}
		out[part] += size
	}
	return out, nil
}

// FakeFolder is the Folder of a Fake that holds left, for RunContract.
func FakeFolder(left map[string]int) Folder {
	f := NewFake()
	for path, size := range left {
		f.Put(path, int64(size))
	}
	return Folder{FileFolder: f,
		Write:  func(_ *testing.T, path string, size int) { f.Put(path, int64(size)) },
		Remove: func(_ *testing.T, path string) { f.Delete(path) },
		Break:  func(*testing.T) { f.Fail(errors.New("the folder cannot be read")) }}
}
