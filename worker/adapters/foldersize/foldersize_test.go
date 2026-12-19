package foldersize_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/worker/adapters/foldersize"
	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/ports/filefoldertest"
	"github.com/stretchr/testify/assert"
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

// A folder outside the worker's parts that the worker may not read, such as
// the lost+found of a volume, is left out, and the rest of the folder is
// measured; one of the worker's own parts it may not read fails the measure,
// since the worker could not tell how full the folder is.
func TestAFolderTheWorkerMayNotReadFailsTheMeasureOnlyInItsOwnParts(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every folder")
	}
	root := t.TempDir()
	write(t, root, "logs/a.log", 10_000)
	write(t, root, "lost+found/x", 10)
	write(t, root, "stray", 20_000)
	locked := filepath.Join(root, "lost+found")
	require.NoError(t, os.Chmod(locked, 0))
	t.Cleanup(func() { _ = unlock(locked) })

	got, err := foldersize.New(root).Measure(context.Background())
	require.NoError(t, err)
	assert.GreaterOrEqual(t, got[filefolder.Logs], int64(10_000))
	assert.GreaterOrEqual(t, got[filefolder.Other], int64(20_000), "the files of other the worker may read count")

	require.NoError(t, unlock(locked))
	own := filepath.Join(root, "logs")
	require.NoError(t, os.Chmod(own, 0))
	t.Cleanup(func() { _ = unlock(own) })
	_, err = foldersize.New(root).Measure(context.Background())
	require.ErrorIs(t, err, fs.ErrPermission)
}

// unlock lets the worker list and enter folder again.
func unlock(folder string) error {
	return os.Chmod(folder, 0o700) //nolint:gosec // G302: a folder needs its execute bit to be entered
}
