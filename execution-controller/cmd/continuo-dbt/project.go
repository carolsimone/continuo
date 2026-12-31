package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// copyProject copies the directory source to the same absolute path under
// workdir and returns the copy's path. Files keep their permissions (setuid,
// setgid and sticky bits included) and modification time, symlinks are copied
// as symlinks, and a directory gets its permissions and modification time once
// its entries are in, so a directory no one may write is copied too. An entry
// already in the copy is replaced.
func copyProject(source, workdir string) (string, error) {
	projectCopy := filepath.Join(workdir, source)
	if err := copyTree(source, projectCopy); err != nil {
		return "", fmt.Errorf("cannot copy the project to %s: %w", projectCopy, err)
	}
	return projectCopy, nil
}

func copyTree(src, dst string) error {
	info, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dst, 0o755); err != nil { //nolint:gosec // G301: the folder takes the project folder's permissions once its entries are in
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		from, to := filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())
		if err := copyEntry(from, to, e.Type()); err != nil {
			return err
		}
	}
	if err := os.Chmod(dst, permissions(info.Mode())); err != nil { //nolint:gosec // G703: a folder of the copy
		return err
	}
	return os.Chtimes(dst, info.ModTime(), info.ModTime())
}

// copyEntry copies one entry of a directory, of type kind, from from to to.
func copyEntry(from, to string, kind fs.FileMode) error {
	switch {
	case kind.IsDir():
		return copyTree(from, to)
	case kind&fs.ModeSymlink != 0:
		target, err := os.Readlink(from)
		if err != nil {
			return err
		}
		if err := removeIfPresent(to); err != nil {
			return err
		}
		return os.Symlink(target, to)
	default:
		return copyFile(from, to)
	}
}

// copyFile copies the file from to to, which it replaces, with from's mode
// and modification time.
func copyFile(from, to string) error {
	info, err := os.Stat(from)
	if err != nil {
		return err
	}
	if err := removeIfPresent(to); err != nil {
		return err
	}
	if err := writeFileFrom(from, to, permissions(info.Mode())); err != nil {
		return err
	}
	return os.Chtimes(to, info.ModTime(), info.ModTime())
}

// writeFileFrom writes the bytes of from to the new file to with mode.
func writeFileFrom(from, to string, mode fs.FileMode) error {
	in, err := os.Open(from) //nolint:gosec // G304: a file of the project being copied
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(to, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600) //nolint:gosec // G304: a file of the copy
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Chmod(to, mode) //nolint:gosec // G703: a file of the copy
}

// permissions are the bits of mode a copy keeps: the permissions and the
// setuid, setgid and sticky bits.
func permissions(mode fs.FileMode) fs.FileMode {
	return mode & (fs.ModePerm | fs.ModeSetuid | fs.ModeSetgid | fs.ModeSticky)
}

func removeIfPresent(p string) error {
	if err := os.Remove(p); err != nil && !errors.Is(err, fs.ErrNotExist) { //nolint:gosec // G703: a path of the copy, or of dbt's target folder
		return err
	}
	return nil
}

// layOverlay lays the files of overlay over the copy of the project. A file
// the copy already holds is replaced, a read-only one included (the copy
// belongs to the user the program runs as), and keeps its mode, so an
// executable wrapper a fix edits stays runnable; a new file takes the
// overlay's mode. A file where the copy holds a directory stops the overlay at
// once, since the copy would no longer be the tree the fix proposes; a
// directory where the copy holds a file is a problem the overlay names, with
// every other one, once the rest is laid. A directory where the copy holds a
// symlink to a directory inside the copy is laid through the symlink, as dbt
// reads the project through it; one whose symlink leads outside the copy is
// such a problem, so nothing beyond the copy changes. Once every file is in,
// each directory of the copy the overlay holds, the copy itself included,
// takes the mode and modification time of the overlay's directory, deepest
// first.
func layOverlay(overlay, projectCopy string) error {
	if info, err := os.Stat(overlay); err != nil || !info.IsDir() {
		return fmt.Errorf("the overlay %s is not a directory", overlay)
	}
	base, err := filepath.EvalSymlinks(projectCopy)
	if err != nil {
		return err
	}
	var problems, laidDirs []string
	err = filepath.WalkDir(overlay, func(src string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(overlay, src)
		if err != nil {
			return err
		}
		if rel == "." {
			laidDirs = append(laidDirs, rel)
			return nil
		}
		dst := filepath.Join(projectCopy, rel)
		existing, statErr := os.Lstat(dst)
		present := statErr == nil
		switch {
		case d.IsDir():
			if present && !existing.IsDir() {
				if problem := symlinkedDirectoryProblem(dst, base, existing); problem != "" {
					problems = append(problems, filepath.ToSlash(rel)+" ("+problem+")")
					return fs.SkipDir
				}
			}
			laidDirs = append(laidDirs, rel)
			return os.MkdirAll(dst, 0o755) //nolint:gosec // G301: the folder takes the overlay folder's permissions once its files are in
		case present && existing.IsDir():
			return fmt.Errorf("the overlay holds a file at %s, where the project holds a directory", filepath.ToSlash(rel))
		case d.Type()&fs.ModeSymlink != 0:
			return copyEntry(src, dst, fs.ModeSymlink)
		case present && existing.Mode().IsRegular():
			mode := permissions(existing.Mode())
			if err := os.Remove(dst); err != nil {
				return err
			}
			return writeFileFrom(src, dst, mode)
		default:
			return copyFile(src, dst)
		}
	})
	if err != nil {
		return err
	}
	for i := len(laidDirs) - 1; i >= 0; i-- {
		if err := copyDirectoryModeAndTime(filepath.Join(overlay, laidDirs[i]), filepath.Join(projectCopy, laidDirs[i])); err != nil {
			return err
		}
	}
	if len(problems) > 0 {
		return fmt.Errorf("cannot lay the overlay over the copy of the project: %s", strings.Join(problems, "; "))
	}
	return nil
}

// copyDirectoryModeAndTime sets the mode and modification time of the
// directory to to those of the directory from.
func copyDirectoryModeAndTime(from, to string) error {
	info, err := os.Stat(from)
	if err != nil {
		return err
	}
	if err := os.Chmod(to, permissions(info.Mode())); err != nil {
		return err
	}
	return os.Chtimes(to, info.ModTime(), info.ModTime())
}

// symlinkedDirectoryProblem says why a directory of the overlay cannot be laid
// at dst, where the copy holds existing, which is not a directory: it is no
// symlink to a directory, or its target is outside base, the copy's resolved
// path. Empty means the overlay is laid through the symlink.
func symlinkedDirectoryProblem(dst, base string, existing fs.FileInfo) string {
	const notADirectory = "the overlay holds a directory where the project holds a file"
	if existing.Mode()&fs.ModeSymlink == 0 {
		return notADirectory
	}
	target, err := filepath.EvalSymlinks(dst)
	if err != nil {
		return notADirectory
	}
	if info, err := os.Stat(target); err != nil || !info.IsDir() {
		return notADirectory
	}
	if target != base && !strings.HasPrefix(target, base+string(filepath.Separator)) {
		return "the project's symlink there leads outside the project"
	}
	return ""
}

// pathWithin is root joined with relative, and ok false when relative is
// absolute or climbs out of root.
func pathWithin(root, relative string) (string, bool) {
	if filepath.IsAbs(relative) {
		return "", false
	}
	joined := filepath.Join(root, relative)
	if joined != root && !strings.HasPrefix(joined, root+string(filepath.Separator)) {
		return "", false
	}
	return joined, true
}

// removeListedPaths removes from the copy each path deleteList names, one per
// line. A path the copy does not hold is skipped, a list that does not exist
// names none, and a path outside the copy, or a directory, stops it.
func removeListedPaths(deleteList, projectCopy string) error {
	raw, err := os.ReadFile(deleteList) //nolint:gosec // G304: the delete list the overlay fetcher wrote
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" {
			continue
		}
		target, ok := pathWithin(projectCopy, line)
		if !ok {
			return fmt.Errorf("cannot remove %s from the copy of the project: it is outside the project", line)
		}
		if info, err := os.Lstat(target); err == nil && info.IsDir() {
			return fmt.Errorf("cannot remove %s from the copy of the project: it is a directory", line)
		}
		if err := removeIfPresent(target); err != nil {
			return err
		}
	}
	return nil
}

// withoutEnv is env without name.
func withoutEnv(env []string, name string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return out
}

// withEnv is env with name set to value, in place of any value it held.
func withEnv(env []string, name, value string) []string {
	out := make([]string, 0, len(env)+1)
	for _, kv := range env {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return append(out, name+"="+value)
}
