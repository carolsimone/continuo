package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeFiles writes each file of files (path relative to root, to its content)
// under root.
func writeFiles(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o750))
		require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	}
}

// chmod sets the mode of p: each test sets the modes the copy and the overlay
// must keep or give.
func chmod(t *testing.T, p string, mode os.FileMode) {
	t.Helper()
	require.NoError(t, os.Chmod(p, mode)) //nolint:gosec // G302: the mode under test, on a file of the test's own temp folder
}

func readFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p) //nolint:gosec // G304: a file of the test's own temp folder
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
	chmod(t, filepath.Join(project, "seeds", "fx.csv"), 0o444)
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, os.Symlink("fx.csv", filepath.Join(project, "seeds", "link.csv")))
	work := filepath.Join(root, "work")

	require.NoError(t, os.Chtimes(filepath.Join(project, "seeds"), stamp, stamp))

	projectCopy, err := copyProject(project, work)
	require.NoError(t, err)

	assert.Equal(t, filepath.Join(work, project), projectCopy)
	assert.Equal(t, "id\n1\n", readFile(t, filepath.Join(projectCopy, "seeds", "fx.csv")))
	assert.Equal(t, os.FileMode(0o444), modeOf(t, filepath.Join(projectCopy, "seeds", "fx.csv")), "a file keeps its mode")
	seeds, err := os.Stat(filepath.Join(projectCopy, "seeds"))
	require.NoError(t, err)
	assert.True(t, stamp.Equal(seeds.ModTime()), "a directory keeps its modification time, got %s", seeds.ModTime())
	target, err := os.Readlink(filepath.Join(projectCopy, "seeds", "link.csv"))
	require.NoError(t, err)
	assert.Equal(t, "fx.csv", target, "a symlink is copied as a symlink")
}

// The copy and the overlay keep a file's setuid, setgid and sticky bits with
// its permissions.
func TestCopyProject_KeepsTheSpecialModeBits(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	writeFiles(t, project, map[string]string{"bin/run": "#!/bin/sh\n", "bin/edited": "#!/bin/sh\n", "shared/x.sql": "select 1\n"})
	require.NoError(t, os.Chmod(filepath.Join(project, "bin", "run"), 0o755|os.ModeSetuid))    //nolint:gosec // G302: the test sets the special bit to check the copy keeps it
	require.NoError(t, os.Chmod(filepath.Join(project, "bin", "edited"), 0o755|os.ModeSetuid)) //nolint:gosec // G302: the test sets the special bit to check the copy keeps it
	require.NoError(t, os.Chmod(filepath.Join(project, "shared"), 0o755|os.ModeSticky))        //nolint:gosec // G302: the test sets the special bit to check the copy keeps it

	projectCopy, err := copyProject(project, filepath.Join(root, "work"))
	require.NoError(t, err)
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"bin/edited": "#!/bin/sh\nexit 0\n"})
	require.NoError(t, layOverlay(overlay, projectCopy))

	assert.Equal(t, os.ModeSticky, fullModeOf(t, filepath.Join(projectCopy, "shared"))&os.ModeSticky, "a copied directory")
	// A file system may drop a file's setuid bit (macOS does for a user's
	// files), so each file is held to the special bits its source holds.
	special := os.ModeSetuid | os.ModeSetgid | os.ModeSticky
	for _, name := range []string{"run", "edited"} {
		assert.Equal(t, fullModeOf(t, filepath.Join(project, "bin", name))&special,
			fullModeOf(t, filepath.Join(projectCopy, "bin", name))&special, "bin/%s", name)
	}
}

func fullModeOf(t *testing.T, p string) os.FileMode {
	t.Helper()
	st, err := os.Lstat(p)
	require.NoError(t, err)
	return st.Mode()
}

// A directory of the image that only its owner may change (mode 0555) is
// copied with its files, and keeps its mode once they are in.
func TestCopyProject_CopiesIntoADirectoryWhoseModeForbidsWriting(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	writeFiles(t, project, map[string]string{"locked/a.sql": "select 1\n"})
	chmod(t, filepath.Join(project, "locked"), 0o555)
	t.Cleanup(func() { chmod(t, filepath.Join(project, "locked"), 0o750) })

	projectCopy, err := copyProject(project, filepath.Join(root, "work"))
	require.NoError(t, err)
	t.Cleanup(func() { chmod(t, filepath.Join(projectCopy, "locked"), 0o750) })

	assert.Equal(t, "select 1\n", readFile(t, filepath.Join(projectCopy, "locked", "a.sql")))
	assert.Equal(t, os.FileMode(0o555), modeOf(t, filepath.Join(projectCopy, "locked")))
}

func TestLayOverlay_ReplacesAndAddsFilesKeepingTheModeOfAFileItReplaces(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"bin/run-seed": "#!/bin/sh\nexit 0\n", "seeds/fx.csv": "id\n1\n"})
	chmod(t, filepath.Join(projectCopy, "bin", "run-seed"), 0o755)
	chmod(t, filepath.Join(projectCopy, "seeds", "fx.csv"), 0o444)
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"bin/run-seed": "#!/bin/sh\nexit 0 # fixed\n", "bin/new-helper": "#!/bin/sh\n",
		"seeds/fx.csv": "id\n1\n2\n", "models/new/m.sql": "select 1\n"})
	chmod(t, filepath.Join(overlay, "bin", "new-helper"), 0o640)

	require.NoError(t, layOverlay(overlay, projectCopy))

	assert.Equal(t, "#!/bin/sh\nexit 0 # fixed\n", readFile(t, filepath.Join(projectCopy, "bin", "run-seed")))
	assert.Equal(t, os.FileMode(0o755), modeOf(t, filepath.Join(projectCopy, "bin", "run-seed")), "a replaced file keeps its mode")
	assert.Equal(t, os.FileMode(0o640), modeOf(t, filepath.Join(projectCopy, "bin", "new-helper")), "a new file keeps the overlay's mode")
	assert.Equal(t, "id\n1\n2\n", readFile(t, filepath.Join(projectCopy, "seeds", "fx.csv")), "a read-only file is replaced")
	assert.Equal(t, "select 1\n", readFile(t, filepath.Join(projectCopy, "models", "new", "m.sql")))
}

// Each directory of the copy the overlay lays files in, the copy itself
// included, takes the mode and modification time of the overlay's directory
// once its files are in, so a project whose image directory no one may write
// is writable where the overlay wrote.
func TestLayOverlay_GivesEachDirectoryItLaysTheOverlaysMode(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"models/a.sql": "select 1\n", "seeds/fx.csv": "id\n"})
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"models/a.sql": "select 2\n"})
	chmod(t, filepath.Join(overlay, "models"), 0o750)
	chmod(t, overlay, 0o755)
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	require.NoError(t, os.Chtimes(filepath.Join(overlay, "models"), stamp, stamp))
	chmod(t, filepath.Join(projectCopy, "seeds"), 0o555)
	chmod(t, projectCopy, 0o555)
	t.Cleanup(func() {
		chmod(t, projectCopy, 0o750)
		chmod(t, filepath.Join(projectCopy, "seeds"), 0o750)
	})

	require.NoError(t, layOverlay(overlay, projectCopy))

	assert.Equal(t, os.FileMode(0o755), modeOf(t, projectCopy), "the copy takes the overlay's mode")
	assert.Equal(t, os.FileMode(0o750), modeOf(t, filepath.Join(projectCopy, "models")))
	models, err := os.Stat(filepath.Join(projectCopy, "models"))
	require.NoError(t, err)
	assert.True(t, stamp.Equal(models.ModTime()), "the directory takes the overlay's modification time, got %s", models.ModTime())
	assert.Equal(t, os.FileMode(0o555), modeOf(t, filepath.Join(projectCopy, "seeds")), "a directory the overlay does not hold keeps its mode")
}

func TestLayOverlay_RefusesAFileWhereTheProjectHoldsADirectory(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"seeds/fx/rates.csv": "id\n1\n"})
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"seeds/fx": "id\n2\n"})

	err := layOverlay(overlay, projectCopy)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the overlay holds a file at seeds/fx, where the project holds a directory")
	assert.NoFileExists(t, filepath.Join(projectCopy, "seeds", "fx", "fx"))
}

func TestLayOverlay_RefusesADirectoryWhereTheProjectHoldsAFile(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"seeds/fx": "id\n1\n"})
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"seeds/fx/rates.csv": "id\n2\n"})

	err := layOverlay(overlay, projectCopy)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot lay the overlay over the copy of the project")
	assert.Contains(t, err.Error(), "seeds/fx")
}

// A directory of the overlay where the project holds a symlink to a directory
// inside the project is laid through the symlink, as dbt reads the project
// through it; a symlink that leads outside the copy is refused, since laying
// files there would change files beyond the copy.
func TestLayOverlay_LaysADirectoryThroughASymlinkInsideTheProjectOnly(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"shared_models/a.sql": "select 1\n"})
	require.NoError(t, os.MkdirAll(filepath.Join(projectCopy, "models"), 0o750))
	require.NoError(t, os.Symlink(filepath.Join("..", "shared_models"), filepath.Join(projectCopy, "models", "shared")))
	writeFiles(t, root, map[string]string{"outside/b.sql": "select 2\n"})
	require.NoError(t, os.Symlink(filepath.Join(root, "outside"), filepath.Join(projectCopy, "models", "elsewhere")))
	overlay := filepath.Join(root, "overlay")
	writeFiles(t, overlay, map[string]string{"models/shared/a.sql": "select 10\n", "models/elsewhere/b.sql": "select 20\n"})

	err := layOverlay(overlay, projectCopy)

	assert.Equal(t, "select 10\n", readFile(t, filepath.Join(projectCopy, "shared_models", "a.sql")), "laid through the symlink")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "models/elsewhere (the project's symlink there leads outside the project)")
	assert.Equal(t, "select 2\n", readFile(t, filepath.Join(root, "outside", "b.sql")), "nothing outside the copy changes")
}

func TestLayOverlay_RefusesAnOverlayThatIsNoDirectory(t *testing.T) {
	root := t.TempDir()
	err := layOverlay(filepath.Join(root, "none"), root)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "is not a directory")
}

func TestRemoveListedPaths_RemovesEachListedFileAndSkipsOneTheCopyDoesNotHold(t *testing.T) {
	root := t.TempDir()
	projectCopy := filepath.Join(root, "copy")
	writeFiles(t, projectCopy, map[string]string{"models/old.sql": "select 1\n", "models/kept.sql": "select 2\n", "models/with space.sql": "x"})
	list := filepath.Join(root, "delete-paths")
	require.NoError(t, os.WriteFile(list, []byte("models/old.sql\n\nmodels/with space.sql\nmodels/never_there.sql"), 0o600))

	require.NoError(t, removeListedPaths(list, projectCopy))

	assert.NoFileExists(t, filepath.Join(projectCopy, "models", "old.sql"))
	assert.NoFileExists(t, filepath.Join(projectCopy, "models", "with space.sql"))
	assert.FileExists(t, filepath.Join(projectCopy, "models", "kept.sql"))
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
		projectCopy := filepath.Join(root, "copy")
		writeFiles(t, projectCopy, map[string]string{"models/kept.sql": "select 2\n"})
		writeFiles(t, root, map[string]string{"outside.sql": "select 3\n"})
		list := filepath.Join(root, "delete-paths")
		require.NoError(t, os.WriteFile(list, []byte(listed+"\n"), 0o600))

		err := removeListedPaths(list, projectCopy)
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
