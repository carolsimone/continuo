// Package foldersize measures the worker's file folder on the disk
// (ports.FileFolder): the bytes the files of each part take.
package foldersize

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/carolsimone/continuo/worker/domain/filefolder"
	"github.com/carolsimone/continuo/worker/service/ports"
)

// Folder is the file folder at root, read through files, the folder's own
// files (os.DirFS of root).
type Folder struct {
	root  string
	files fs.FS
}

var _ ports.FileFolder = (*Folder)(nil)

// New returns the file folder at root.
func New(root string) *Folder { return &Folder{root: root, files: os.DirFS(root)} }

// Measure implements ports.FileFolder: it walks the folder and sums, by part,
// the bytes each regular file takes on the disk, its allocated blocks, so a
// small file counts the whole block it holds. A file or folder removed while
// it walks is left out, and so is a folder outside the worker's own parts
// that the worker may not read, such as the lost+found of a volume, which the
// worker did not make, or one it may list but not enter; a folder of its own
// parts it may not read fails the measure.
func (f *Folder) Measure(ctx context.Context) (map[string]int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(filefolder.Parts()))
	for _, p := range filefolder.Parts() {
		out[p] = 0
	}
	entries, err := fs.ReadDir(f.files, ".")
	if err != nil {
		return nil, fmt.Errorf("read the file folder %s: %w", f.root, err)
	}
	for _, e := range entries {
		part := filefolder.Other
		if e.IsDir() {
			part = filefolder.PartOf(e.Name())
		}
		n, err := f.onDisk(ctx, e.Name(), part == filefolder.Other)
		if err != nil {
			return nil, err
		}
		out[part] += n
	}
	return out, nil
}

// onDisk is the bytes the regular files at name, a file or a folder of the
// file folder, take on the disk; skipUnreadable leaves out a folder under
// name the worker may not read or enter, where it would fail.
func (f *Folder) onDisk(ctx context.Context, name string, skipUnreadable bool) (int64, error) {
	var total int64
	err := fs.WalkDir(f.files, name, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			switch {
			case errors.Is(err, fs.ErrNotExist):
				return nil
			case skipUnreadable && errors.Is(err, fs.ErrPermission) && d != nil && d.IsDir():
				return fs.SkipDir
			}
			return fmt.Errorf("measure %s: %w", filepath.Join(f.root, filepath.FromSlash(p)), err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			// A file the worker may not stat lies in a folder it may list
			// but not enter, which skipUnreadable leaves out too.
			if errors.Is(err, fs.ErrNotExist) || (skipUnreadable && errors.Is(err, fs.ErrPermission)) {
				return nil
			}
			return fmt.Errorf("measure %s: %w", filepath.Join(f.root, filepath.FromSlash(p)), err)
		}
		total += allocated(info)
		return nil
	})
	return total, err
}

// allocated is the bytes the file of info takes on the disk: its blocks of
// 512 bytes, as stat reports them, or its length where the system reports no
// blocks.
func allocated(info fs.FileInfo) int64 {
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		return st.Blocks * 512
	}
	return info.Size()
}
