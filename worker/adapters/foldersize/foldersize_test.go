package foldersize_test

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/foldersize"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/require"
)

// The adapter measures a real folder on the disk, which holds the files a
// worker that stopped left before the adapter opens it.
func TestTheFolderKeepsTheContract(t *testing.T) {
	filefoldertest.RunContract(t, func(t *testing.T, left map[string]int) filefoldertest.Folder {
		root := t.TempDir()
		for path, size := range left {
			write(t, root, path, size)
		}
		return filefoldertest.Folder{FileFolder: foldersize.New(root),
			Write: func(t *testing.T, path string, size int) { write(t, root, path, size) },
			Remove: func(t *testing.T, path string) {
				require.NoError(t, os.Remove(filepath.Join(root, filepath.FromSlash(path))))
			},
			Break: func(t *testing.T) { require.NoError(t, os.RemoveAll(root)) }}
	})
}

func write(t testing.TB, root, path string, size int) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(path))
	require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o700))
	require.NoError(t, os.WriteFile(full, make([]byte, size), 0o600))
}

// A folder the worker cannot read fails the measure, naming the folder.
func TestAFolderThatCannotBeReadFailsTheMeasure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "gone")
	_, err := foldersize.New(root).Measure(context.Background())
	require.ErrorContains(t, err, root)
}

// endsAfter is a context whose Err reports it ended after its first n calls,
// so a test ends a measure in the middle of its walk.
type endsAfter struct {
	context.Context
	n     int
	calls int
}

func (c *endsAfter) Err() error {
	c.calls++
	if c.calls > c.n {
		return context.Canceled
	}
	return nil
}

// A measure whose context ends while it walks fails with the context's error.
func TestAMeasureFailsWhenItsContextEndsWhileItWalks(t *testing.T) {
	root := t.TempDir()
	for i := range 20 {
		write(t, root, filepath.Join("logs", "job-1", strconv.Itoa(i)+".log"), 10)
	}
	ctx := &endsAfter{Context: context.Background(), n: 3}
	_, err := foldersize.New(root).Measure(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
