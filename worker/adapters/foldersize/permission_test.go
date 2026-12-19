package foldersize

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// deniedFiles is a folder on the disk as a worker sees it that may not read
// some of its folders: listing a folder of noRead, and reading what a file in
// a folder of noEnter takes on the disk, fail with fs.ErrPermission, as the
// system answers for a folder without its read or its execute permission.
// It denies whatever user runs the test, root included.
type deniedFiles struct {
	fs.FS
	noRead, noEnter map[string]bool
}

func (d deniedFiles) ReadDir(name string) ([]fs.DirEntry, error) {
	if d.noRead[name] {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrPermission}
	}
	entries, err := fs.ReadDir(d.FS, name)
	if err != nil || !d.noEnter[name] {
		return entries, err
	}
	denied := make([]fs.DirEntry, len(entries))
	for i, e := range entries {
		denied[i] = deniedEntry{e}
	}
	return denied, nil
}

// deniedEntry is a file of a folder the worker may list but not enter.
type deniedEntry struct{ fs.DirEntry }

func (e deniedEntry) Info() (fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "lstat", Path: e.Name(), Err: fs.ErrPermission}
}

// A folder outside the worker's parts that the worker may not read or enter,
// such as the lost+found of a volume, is left out, and the rest of the folder
// is measured; one of the worker's own parts it may not read or enter fails
// the measure, since the worker could not tell how full the folder is.
func TestAFolderTheWorkerMayNotReadFailsTheMeasureOnlyInItsOwnParts(t *testing.T) {
	root := t.TempDir()
	for path, size := range map[string]int{"logs/a.log": 10_000, "lost+found/x": 10, "stray": 20_000} {
		full := filepath.Join(root, filepath.FromSlash(path))
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0o700))
		require.NoError(t, os.WriteFile(full, make([]byte, size), 0o600))
	}
	measure := func(noRead, noEnter string) (map[string]int64, error) {
		f := &Folder{root: root, files: deniedFiles{FS: os.DirFS(root), noRead: map[string]bool{noRead: true}, noEnter: map[string]bool{noEnter: true}}}
		return f.Measure(context.Background())
	}

	for name, denied := range map[string][2]string{"may not read": {"lost+found", ""}, "may list but not enter": {"", "lost+found"}} {
		got, err := measure(denied[0], denied[1])
		require.NoError(t, err, "a folder outside the parts the worker %s is left out", name)
		assert.GreaterOrEqual(t, got[filefolder.Logs], int64(10_000), name)
		assert.GreaterOrEqual(t, got[filefolder.Other], int64(20_000), "%s: the files of other the worker may read count", name)
	}
	for name, denied := range map[string][2]string{"may not read": {"logs", ""}, "may list but not enter": {"", "logs"}} {
		_, err := measure(denied[0], denied[1])
		require.ErrorIs(t, err, fs.ErrPermission, "a folder of the worker's parts it %s fails the measure", name)
		assert.ErrorContains(t, err, filepath.Join(root, "logs"), name)
	}
}
