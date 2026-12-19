package foldersize_test

import (
	"context"
	"os"
	"path/filepath"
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
			}}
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

// A measure stops once its context ends.
func TestAMeasureStopsOnceItsContextEnds(t *testing.T) {
	root := t.TempDir()
	write(t, root, "logs/a.log", 10)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := foldersize.New(root).Measure(ctx)
	require.ErrorIs(t, err, context.Canceled)
}
