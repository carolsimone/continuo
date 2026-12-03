package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeFiles writes each file of files (path relative to root, to its content)
// under root.
func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o644))
	}
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	require.NoError(t, err)
	return string(b)
}

func modeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	st, err := os.Lstat(p)
	require.NoError(t, err)
	return st.Mode().Perm()
}

func TestCopyProject_CopiesTheProjectToTheSameAbsolutePathUnderTheWorkdir(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "image", "project")
	writeFiles(t, project, map[string]string{"dbt_project.yml": "name: finance\n", "seeds/fx.csv": "id\n1\n"})
	require.NoError(t, os.Chmod(filepath.Join(project, "seeds", "fx.csv"), 0o444))
	require.NoError(t, os.Symlink("fx.csv", filepath.Join(project, "seeds", "link.csv")))
	work := filepath.Join(root, "work")

	copy, err := copyProject(project, work)
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(work, project), copy)
	assert.Equal(t, "id\n1\n", readFile(t, filepath.Join(copy, "seeds", "fx.csv")))
	assert.Equal(t, os.FileMode(0o444), modeOf(t, filepath.Join(copy, "seeds", "fx.csv")), "a file keeps its mode")
	target, err := os.Readlink(filepath.Join(copy, "seeds", "link.csv"))
	require.NoError(t, err)
	assert.Equal(t, "fx.csv", target, "a symlink is copied as a symlink")
}

// A directory of the image that only its owner may change (mode 0555) is
// copied with its files, and keeps its mode once they are in.
func TestCopyProject_CopiesIntoADirectoryWhoseModeForbidsWriting(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	writeFiles(t, project, map[string]string{"locked/a.sql": "select 1\n"})
	require.NoError(t, os.Chmod(filepath.Join(project, "locked"), 0o555))
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(project, "locked"), 0o755) })

	copy, err := copyProject(project, filepath.Join(root, "work"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(copy, "locked"), 0o755) })

	assert.Equal(t, "select 1\n", readFile(t, filepath.Join(copy, "locked", "a.sql")))
	assert.Equal(t, os.FileMode(0o555), modeOf(t, filepath.Join(copy, "locked")))
}

func TestLayOverlay_ReplacesAndAddsFilesKeepingTheModeOfAFileItReplaces(t *testing.T) {
	root := t.TempDir()
	copy := filepath.Join(root, "copy")
	writeFiles(t, copy, map[string]string{"bin/run-seed": "#!/bin/sh\nexit 0\n", "seeds/fx.csv": "id\n1\n"})
	require.NoError(t, os.Chmod(filepath.Join(copy, "bin", "run-seed"), 0o755))
	require.NoError(t, os.Chmod(filepath.Join(copy, "seeds", "fx.csv"), 0o444))
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"bin/run-seed": "#!/bin/sh\nexit 0 # fixed\n", "bin/new-helper": "#!/bin/sh\n",
		"seeds/fx.csv": "id\n1\n2\n", "models/new/m.sql": "select 1\n"})

	require.NoError(t, layOverlay(overlay, copy))

	assert.Equal(t, "#!/bin/sh\nexit 0 # fixed\n", readFile(t, filepath.Join(copy, "bin", "run-seed")))
	assert.Equal(t, os.FileMode(0o755), modeOf(t, filepath.Join(copy, "bin", "run-seed")), "a replaced file keeps its mode")
	assert.Equal(t, os.FileMode(0o644), modeOf(t, filepath.Join(copy, "bin", "new-helper")), "a new file keeps the overlay's mode")
	assert.Equal(t, "id\n1\n2\n", readFile(t, filepath.Join(copy, "seeds", "fx.csv")), "a read-only file is replaced")
	assert.Equal(t, "select 1\n", readFile(t, filepath.Join(copy, "models", "new", "m.sql")))
}

func TestLayOverlay_RefusesAFileWhereTheProjectHoldsADirectory(t *testing.T) {
	root := t.TempDir()
	copy := filepath.Join(root, "copy")
	writeFiles(t, copy, map[string]string{"seeds/fx/rates.csv": "id\n1\n"})
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"seeds/fx": "id\n2\n"})

	err := layOverlay(overlay, copy)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the overlay holds a file at seeds/fx, where the project holds a directory")
	assert.NoFileExists(t, filepath.Join(copy, "seeds", "fx", "fx"))
}

func TestLayOverlay_RefusesADirectoryWhereTheProjectHoldsAFile(t *testing.T) {
	root := t.TempDir()
	copy := filepath.Join(root, "copy")
	writeFiles(t, copy, map[string]string{"seeds/fx": "id\n1\n"})
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"seeds/fx/rates.csv": "id\n2\n"})

	err := layOverlay(overlay, copy)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot lay the overlay over the copy of the project")
	assert.Contains(t, err.Error(), "seeds/fx")
}

func TestLayOverlay_RefusesAnOverlayThatIsNoDirectory(t *testing.T) {
	root := t.TempDir()
	err := layOverlay(filepath.Join(root, "none"), root)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is not a directory")
}

func TestRemoveListedPaths_RemovesEachListedFileAndSkipsOneTheCopyDoesNotHold(t *testing.T) {
	root := t.TempDir()
	copy := filepath.Join(root, "copy")
	writeFiles(t, copy, map[string]string{"models/old.sql": "select 1\n", "models/kept.sql": "select 2\n", "models/with space.sql": "x"})
	list := filepath.Join(root, "delete-paths")
	require.NoError(t, os.WriteFile(list, []byte("models/old.sql\n\nmodels/with space.sql\nmodels/never_there.sql"), 0o644))

	require.NoError(t, removeListedPaths(list, copy))

	assert.NoFileExists(t, filepath.Join(copy, "models", "old.sql"))
	assert.NoFileExists(t, filepath.Join(copy, "models", "with space.sql"))
	assert.FileExists(t, filepath.Join(copy, "models", "kept.sql"))
}

func TestRemoveListedPaths_ADeleteListThatDoesNotExistRemovesNothing(t *testing.T) {
	root := t.TempDir()
	writeFiles(t, root, map[string]string{"kept.sql": "x"})
	require.NoError(t, removeListedPaths(filepath.Join(root, "none"), root))
	assert.FileExists(t, filepath.Join(root, "kept.sql"))
}

func TestRemoveListedPaths_RefusesAPathItCannotRemove(t *testing.T) {
	for listed, why := range map[string]string{
		"models":         "it is a directory",
		"../outside.sql": "it is outside the project",
		"/etc/passwd":    "it is outside the project",
	} {
		root := t.TempDir()
		copy := filepath.Join(root, "copy")
		writeFiles(t, copy, map[string]string{"models/kept.sql": "select 2\n"})
		writeFiles(t, root, map[string]string{"outside.sql": "select 3\n"})
		list := filepath.Join(root, "delete-paths")
		require.NoError(t, os.WriteFile(list, []byte(listed+"\n"), 0o644))

		err := removeListedPaths(list, copy)
		require.Error(t, err, listed)
		assert.Equal(t, "cannot remove "+listed+" from the copy of the project: "+why, err.Error())
		assert.FileExists(t, filepath.Join(root, "outside.sql"))
	}
}

func TestPathWithin_RefusesAnAbsolutePathAndOneThatClimbsOut(t *testing.T) {
	_, ok := pathWithin("/copy", "/etc")
	assert.False(t, ok)
	_, ok = pathWithin("/copy", "a/../../etc")
	assert.False(t, ok)
	p, ok := pathWithin("/copy", ".")
	assert.True(t, ok)
	assert.Equal(t, "/copy", p)
	p, ok = pathWithin("/copy", "-dbt")
	assert.True(t, ok)
	assert.Equal(t, "/copy/-dbt", p)
}
