package main

import (
	"archive/tar"
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The manifest testdata/compiled-code/manifest.json holds and the archive
// testdata/compiled-code/compiled-code.tar continuo-dbt writes from it, which
// go test -run TestRun_TheArchiveHolds -update rewrites: the format of every
// stored compile's compiled/ folder, each member a node's compiled code.
const (
	fixtureManifest = "testdata/compiled-code/manifest.json"
	fixtureArchive  = "testdata/compiled-code/compiled-code.tar"
)

var updateArchive = flag.Bool("update", false, "rewrite "+fixtureArchive)

// compileCommand is what the compile container runs through continuo-dbt.
var compileCommand = []string{"dbt", "compile"}

// archiveOptions are the options that make continuo-dbt write the archive of
// the manifest at manifest to archive once the command succeeded.
func archiveOptions(manifest, archive string) []string {
	return []string{"--manifest=" + manifest, "--compiled-code=" + archive}
}

// runWithoutWorkdir runs continuo-dbt with options and no --workdir to its
// end, as the compile container of a compile Job without a fix runs it: its
// exit status, termination message and output.
func (b box) runWithoutWorkdir(t *testing.T, options []string, command []string, env ...string) (int, string, string) {
	t.Helper()
	return b.finish(t, b.startWith(t, options, command, env...))
}

// fixture copies the fixture manifest into the box and returns its path and
// the path of the archive to write beside it.
func (b box) fixture(t *testing.T) (string, string) {
	t.Helper()
	raw, err := os.ReadFile(fixtureManifest)
	require.NoError(t, err)
	target := filepath.Join(b.root, "compile-target")
	require.NoError(t, os.MkdirAll(target, 0o750))
	manifest := filepath.Join(target, "manifest.json")
	require.NoError(t, os.WriteFile(manifest, raw, 0o600)) //nolint:gosec // G703: a file under the test's own temporary folder
	return manifest, filepath.Join(target, "compiled-code.tar")
}

// members reads the archive at path: each member's name and text, in order.
func members(t *testing.T, path string) ([]string, map[string]string) {
	t.Helper()
	f, err := os.Open(path) //nolint:gosec // G304: the archive the test wrote
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	var names []string
	texts := map[string]string{}
	tr := tar.NewReader(f)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return names, texts
		}
		require.NoError(t, err)
		require.Equal(t, byte(tar.TypeReg), h.Typeflag, "%s is a regular file", h.Name)
		body, err := io.ReadAll(tr)
		require.NoError(t, err)
		names = append(names, h.Name)
		texts[h.Name] = string(body)
	}
}

// Once dbt compiled the project, continuo-dbt writes the archive of the
// manifest's compiled code, byte for byte the expected archive: one member per
// node with compiled code, named <unique_id>.sql or <unique_id>.py for a
// Python model, sorted by name, with no time, owner or mode of the pod, and no
// member for a node without compiled code. The same manifest gives the same
// bytes.
func TestRun_TheArchiveHoldsEachNodesCompiledCodeAsTheCompileJobWroteIt(t *testing.T) {
	b := newBox(t)
	manifest, archive := b.fixture(t)
	if *updateArchive {
		code, _, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
		require.Equal(t, 0, code, out)
		written, err := os.ReadFile(archive) //nolint:gosec // G304: the archive the test wrote
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(fixtureArchive, written, 0o600)) //nolint:gosec // G703: the package's own golden file
	}
	want, err := os.ReadFile(fixtureArchive)
	require.NoError(t, err)

	for range 2 {
		code, msg, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
		require.Equal(t, 0, code, out)
		assert.Empty(t, msg)
		got, err := os.ReadFile(archive) //nolint:gosec // G304: the archive the test wrote
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	names, texts := members(t, archive)
	assert.Equal(t, []string{"model.svc.orders.sql", "model.svc.scores.py", "snapshot.svc.orders_snapshot.sql",
		"test.svc.not_null_orders_order_id.5c1e2a.sql"}, names)
	assert.Equal(t, map[string]string{
		"model.svc.orders.sql":                         "select o.order_id from \"analytics\".\"stg_orders\" o\n",
		"model.svc.scores.py":                          "def model(dbt, session):\n    return session.table('x')\n",
		"snapshot.svc.orders_snapshot.sql":             "select * from \"analytics\".\"orders\"",
		"test.svc.not_null_orders_order_id.5c1e2a.sql": "select * from \"analytics\".\"orders\" where order_id is null",
	}, texts)
}

// The archive is readable by every user, whatever the container's umask: the
// worker's stage-out step reads it as another user.
func TestRun_TheArchiveIsReadableByEveryUser(t *testing.T) {
	b := newBox(t)
	manifest, archive := b.fixture(t)
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)

	code, _, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)

	require.Equal(t, 0, code, out)
	assert.Equal(t, os.FileMode(0o644), modeOf(t, archive))
}

// A member name and its text keep every character of the node's unique_id and
// compiled code, in UTF-8, and a manifest with no compiled code gives an
// archive with no member.
func TestRun_TheArchiveKeepsTheTextOfEachNodeInUTF8(t *testing.T) {
	b := newBox(t)
	_, archive := b.fixture(t)
	manifest := filepath.Join(b.root, "utf8.json")
	require.NoError(t, os.WriteFile(manifest, []byte(`{"nodes": {
		"model.svc.café": {"resource_type": "model", "language": "sql", "compiled_code": "select 'é' as e"},
		"seed.svc.fx": {"resource_type": "seed"}}}`), 0o600))

	code, _, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)

	require.Equal(t, 0, code, out)
	names, texts := members(t, archive)
	assert.Equal(t, []string{"model.svc.café.sql"}, names)
	assert.Equal(t, "select 'é' as e", texts["model.svc.café.sql"])

	require.NoError(t, os.WriteFile(manifest, []byte(`{"nodes": {"seed.svc.fx": {"resource_type": "seed"}}}`), 0o600))
	code, _, out = b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
	require.Equal(t, 0, code, out)
	names, _ = members(t, archive)
	assert.Empty(t, names)
}

// When dbt compiled the project and the archive cannot be written, the
// program exits 3 and names compiled_code_unwritten on the termination
// message, which execution-controller reads back; it leaves no archive.
func TestRun_AnArchiveThatCannotBeWrittenIsCompiledCodeUnwritten(t *testing.T) {
	for name, c := range map[string]struct {
		manifest string
		archive  func(b box) string
		says     string
	}{
		"a folder the archive cannot be written into": {manifest: "fixture",
			archive: func(b box) string { return filepath.Join(b.root, "no-such-folder", "compiled-code.tar") },
			says:    "cannot write the compiled code archive"},
		"a manifest that cannot be read": {manifest: "",
			says: "cannot read the manifest"},
		"a manifest that is null": {manifest: `null`,
			says: "cannot read the compiled code of the manifest's nodes"},
		"a manifest that is no JSON": {manifest: `{not json`,
			says: "cannot read the compiled code of the manifest's nodes"},
		"nodes that are no object": {manifest: `{"nodes": ["model.svc.orders"]}`,
			says: "cannot read the compiled code of the manifest's nodes"},
		"a unique_id with a slash": {manifest: `{"nodes": {"model.svc/../x": {"compiled_code": "select 1"}}}`,
			says: `the manifest names a node "model.svc/../x" whose unique_id cannot name a file`},
		"a unique_id with a control character": {manifest: `{"nodes": {"model.svc\u0001x": {"compiled_code": "select 1"}}}`,
			says: "whose unique_id cannot name a file"},
		"an empty unique_id": {manifest: `{"nodes": {"": {"compiled_code": "select 1"}}}`,
			says: "whose unique_id cannot name a file"},
	} {
		t.Run(name, func(t *testing.T) {
			b := newBox(t)
			manifest, archive := b.fixture(t)
			switch c.manifest {
			case "fixture":
			case "":
				manifest = filepath.Join(b.root, "no-such-manifest.json")
			default:
				require.NoError(t, os.WriteFile(manifest, []byte(c.manifest), 0o600))
			}
			if c.archive != nil {
				archive = c.archive(b)
			}

			code, msg, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)

			assert.Equal(t, 3, code, out)
			assert.True(t, strings.HasPrefix(msg, "compiled_code_unwritten: "), msg)
			assert.Contains(t, msg, c.says)
			assert.NoFileExists(t, archive)
			leftovers, err := filepath.Glob(filepath.Join(filepath.Dir(archive), ".compiled-code-*"))
			require.NoError(t, err)
			assert.Empty(t, leftovers, "no partial archive stays")
		})
	}
}

// A compile that failed keeps dbt's exit status and leaves no archive, not
// even one an earlier run wrote at the same place: an archive at FILE is
// always of the manifest the last command wrote.
func TestRun_AFailedCompileLeavesNoArchive(t *testing.T) {
	b := newBox(t)
	manifest, archive := b.fixture(t)
	code, _, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
	require.Equal(t, 0, code, out)
	require.FileExists(t, archive, "an earlier compile wrote its archive")

	code, msg, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand, "FAKE_EXIT=2")
	assert.Equal(t, 2, code, out)
	assert.Empty(t, msg)
	assert.NoFileExists(t, archive, "the earlier archive is gone once the command ran again")

	require.NoError(t, os.WriteFile(archive, []byte("an earlier archive"), 0o600))
	require.NoError(t, os.WriteFile(manifest, []byte(`{not json`), 0o600))
	code, msg, out = b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
	assert.Equal(t, 3, code, out)
	assert.True(t, strings.HasPrefix(msg, "compiled_code_unwritten: "), msg)
	assert.NoFileExists(t, archive, "a compile whose archive could not be written leaves no earlier one")
}

// An earlier archive is removed before any other step, so a run whose copy
// of the project fails leaves none either; a place the program cannot
// remove, such as a folder, is refused before the command runs.
func TestRun_TheEarlierArchiveGoesBeforeAnyStep(t *testing.T) {
	b := newBox(t)
	manifest, archive := b.fixture(t)
	require.NoError(t, os.WriteFile(archive, []byte("an earlier archive"), 0o600))
	code, _, out := b.run(t, append([]string{"--overlay=" + filepath.Join(b.root, "no-such-overlay")}, archiveOptions(manifest, archive)...),
		compileCommand)
	assert.NotEqual(t, 0, code, out)
	assert.NoFileExists(t, archive, "a run whose overlay step failed leaves no earlier archive")

	require.NoError(t, os.MkdirAll(filepath.Join(archive, "inside"), 0o750))
	code, msg, out := b.runWithoutWorkdir(t, archiveOptions(manifest, archive), compileCommand)
	assert.Equal(t, 3, code, out)
	assert.True(t, strings.HasPrefix(msg, "compiled_code_unwritten: "), msg)
	assert.Contains(t, msg, "is no file")
	assert.NoFileExists(t, filepath.Join(b.out, "cwd"), "the command never ran")
	assert.DirExists(t, archive, "a folder is never removed")
}

// With a workdir, as the compile container of a fix's compile runs it, the
// command runs in the copy and the archive is written from the manifest
// --manifest names once it succeeded.
func TestRun_TheArchiveIsWrittenAfterTheCommandRanInTheCopy(t *testing.T) {
	b := newBox(t)
	manifest, archive := b.fixture(t)
	code, _, out := b.run(t, archiveOptions(manifest, archive), compileCommand)
	require.Equal(t, 0, code, out)
	assert.Equal(t, b.copyOf(), strings.TrimSpace(readFile(t, filepath.Join(b.out, "cwd"))))
	names, _ := members(t, archive)
	assert.Len(t, names, 4)
}

// Without --workdir the command runs in the directory the program starts in,
// the image's own project, and nothing is copied.
func TestRun_WithoutAWorkdirTheCommandRunsWhereTheProgramStarts(t *testing.T) {
	b := newBox(t)
	code, msg, out := b.runWithoutWorkdir(t, nil, compileCommand, "PWD="+b.project)
	require.Equal(t, 0, code, out)
	assert.Empty(t, msg)
	assert.Equal(t, b.project, strings.TrimSpace(readFile(t, filepath.Join(b.out, "cwd"))))
	assert.Equal(t, "compile", strings.TrimSpace(readFile(t, filepath.Join(b.out, "args"))))
	assert.NoDirExists(t, b.work)
}

// An option that writes into the project needs the copy --workdir makes: the
// image's own project is never changed, so each is refused without it before
// the command runs.
func TestRun_AStepThatWritesIntoTheProjectNeedsAWorkdir(t *testing.T) {
	for _, options := range [][]string{
		{"--overlay=/shared/overlay"},
		{"--overlay=/shared/overlay", "--delete-list=/shared/overlay-delete-paths"},
		{"--full-refresh=analytics.fx"},
		{"--seed-load=trino"},
	} {
		b := newBox(t)
		code, msg, out := b.runWithoutWorkdir(t, options, seedCommand)
		assert.Equal(t, 2, code, "%v: %s", options, out)
		assert.Contains(t, msg, "without --workdir", "%v", options)
		assert.NoFileExists(t, filepath.Join(b.out, "cwd"), "%v: the command never ran", options)
	}
}
