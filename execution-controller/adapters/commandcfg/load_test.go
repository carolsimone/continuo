package commandcfg

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, nil))
}

// captureLogger returns a logger whose output lands in the returned buffer,
// so a test can assert on what Load warned about.
func captureLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

// writeConfig writes content as a dbt-commands.yaml in a temp dir and returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dbt-commands.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

// completeDefault is a complete default block reused by valid-config tests.
const completeDefault = `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`

func TestLoad_EmptyPathUsesDefaults(t *testing.T) {
	r, err := Load("", testLogger())
	require.NoError(t, err)
	assert.Equal(t, []string{"dbt", "run", "--select", "t"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "t"))
}

func TestLoad_MissingFileUsesDefaults(t *testing.T) {
	r, err := Load(filepath.Join(t.TempDir(), "does-not-exist.yaml"), testLogger())
	require.NoError(t, err)
	assert.Equal(t, []string{"dbt", "seed", "--select", "t"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationRun, pkg_model.NodeTypeDbtSeed, "t"))
}

func TestLoad_ValidCompleteFile(t *testing.T) {
	path := writeConfig(t, completeDefault+`
projects:
  customname:
    run:        ["customname-dbt", "run", "--select", "{{ node }}"]
    seed:       ["customname-dbt", "seed", "--select", "{{ node }}"]
    snapshot:   ["customname-dbt", "snapshot", "--select", "{{ node }}"]
    test:       ["customname-dbt", "test", "--select", "{{ node }}"]
    build:      ["customname-dbt", "build", "--select", "{{ node }}"]
    seed_build: ["customname-dbt", "seed", "--select", "{{ node }}"]
    parse:      ["customname-dbt", "parse"]
    compile:
      command:       ["customname-dbt", "compile", "--profiles-dir", "/project"]
      manifest_path: "/project/target/manifest.json"
`)
	r, err := Load(path, testLogger())
	require.NoError(t, err)
	assert.Equal(t, []string{"customname-dbt", "test", "--select", "x"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationTest, pkg_model.NodeTypeDbtModel, "x"))
}

func TestLoad_FileWithoutDefaultIsError(t *testing.T) {
	path := writeConfig(t, `
projects:
  customname:
    run:        ["customname-dbt", "run", "--select", "{{ node }}"]
    seed:       ["customname-dbt", "seed", "--select", "{{ node }}"]
    snapshot:   ["customname-dbt", "snapshot", "--select", "{{ node }}"]
    test:       ["customname-dbt", "test", "--select", "{{ node }}"]
    build:      ["customname-dbt", "build", "--select", "{{ node }}"]
    seed_build: ["customname-dbt", "seed", "--select", "{{ node }}"]
    compile:
      command:       ["customname-dbt", "compile"]
      manifest_path: "/p/m.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default: required")
}

func TestLoad_IncompleteDefaultIsError(t *testing.T) {
	path := writeConfig(t, `
default:
  run: ["dbt", "run", "--select", "{{ node }}"]
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default: incomplete command set, missing")
}

// A partial project override — the original finance bug — is now a boot error.
func TestLoad_PartialProjectOverrideIsError(t *testing.T) {
	path := writeConfig(t, completeDefault+`
projects:
  customname:
    run:  ["customname-dbt", "run", "--select", "{{ node }}"]
    seed: ["customname-dbt", "seed", "--select", "{{ node }}"]
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "projects.customname: incomplete command set, missing")
	assert.Contains(t, err.Error(), "test")
	assert.Contains(t, err.Error(), "build")
	assert.Contains(t, err.Error(), "compile")
	assert.Contains(t, err.Error(), "snapshot")
	assert.Contains(t, err.Error(), "seed_build")
	assert.Contains(t, err.Error(), "parse")
}

func TestLoad_MissingParseKeyIsFatal(t *testing.T) {
	// The default block defines the seven old keys but no parse; parse is now
	// required, so this must fail completeness with the missing key named.
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing [parse]")
}

func TestLoad_PartialParsePathMustBeAbsolute(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:             ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path:       "/p/target/manifest.json"
    partial_parse_path:  "relative/path"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be an absolute path")
}

// PartialParsePath must live in the same directory as ManifestPath: the
// execution-controller mounts the parse-cache emptyDir at dirname(PartialParsePath) in
// every run/seed/build pod for the team's image, and a directory that
// differs from the --target-path dbt actually writes both artifacts into
// would shadow the team's real project files (dbt_project.yml, models/, …)
// instead of just the disposable target dir.
func TestLoad_PartialParsePathSameDirAsManifestPathPasses(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:             ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path:       "/project/target/manifest.json"
    partial_parse_path:  "/project/target/partial_parse.msgpack"
`)
	_, err := Load(path, testLogger())
	require.NoError(t, err)
}

func TestLoad_PartialParsePathDifferentDirFromManifestPathFails(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:             ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path:       "/project/target/manifest.json"
    partial_parse_path:  "/project/partial_parse.msgpack"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "must live in the same directory as manifest_path")
}

func TestLoad_ValidationErrors(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "malformed yaml",
			yaml:    "default: [not a map",
			wantErr: "parse dbt commands config",
		},
		{
			// A typo'd top-level key is now tolerated (warn + ignore, see
			// TestLoad_UnknownFieldWarnsAndLoads) rather than a distinct
			// "field not found" error — but "default" was never actually
			// set, so completeness validation still catches it, just with a
			// different message.
			name:    "unknown top-level key leaves default unset",
			yaml:    "defualt:\n  run: [\"dbt\"]",
			wantErr: "default: required and must define every command",
		},
		{
			// Same tolerance applies inside an opSet: the typo'd key is
			// dropped, so "run" was never actually set and completeness
			// validation reports it missing.
			name:    "unknown operation key leaves run unset",
			yaml:    "default:\n  runn: [\"dbt\", \"run\", \"--select\", \"{{ node }}\"]",
			wantErr: "default: incomplete command set, missing",
		},
		{
			name:    "empty argv reported before completeness",
			yaml:    "default:\n  run: []",
			wantErr: "default.run: must not be empty",
		},
		{
			name:    "run missing node placeholder reported before completeness",
			yaml:    "default:\n  run: [\"dbt\", \"run\"]",
			wantErr: "default.run: missing required {{ node }} placeholder",
		},
		{
			name:    "unknown placeholder",
			yaml:    "default:\n  run: [\"dbt\", \"run\", \"--select\", \"{{ nodename }}\"]",
			wantErr: "default.run: unknown placeholder {{ nodename }}",
		},
		{
			name:    "target_schema outside seed_build",
			yaml:    "default:\n  run: [\"dbt\", \"run\", \"--select\", \"{{ node }}\", \"--schema\", \"{{ target_schema }}\"]",
			wantErr: "default.run: unknown placeholder {{ target_schema }}",
		},
		{
			name:    "compile with placeholder",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\", \"{{ node }}\"]\n    manifest_path: \"/p/m.json\"",
			wantErr: "default.compile.command: unknown placeholder {{ node }}",
		},
		{
			name:    "compile relative manifest_path",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"target/manifest.json\"",
			wantErr: "default.compile.manifest_path: must be an absolute path",
		},
		{
			name:    "compile empty command",
			yaml:    "default:\n  compile:\n    command: []\n    manifest_path: \"/p/m.json\"",
			wantErr: "default.compile.command: must not be empty",
		},
		{
			name:    "compile without manifest_path",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]",
			wantErr: "default.compile.manifest_path: required",
		},
		{
			name:    "compile manifest_path with placeholder",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/project/{{ node }}/manifest.json\"",
			wantErr: "default.compile.manifest_path: placeholders are not allowed",
		},
		{
			name:    "compile names its own target path",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\", \"--target-path\", \"out\"]\n    manifest_path: \"/project/out/manifest.json\"",
			wantErr: "default.compile.command: names --target-path, which keeps dbt from writing into the compile Job's scratch folder",
		},
		{
			name: "compile names its own target path in the equals form",
			yaml: completeDefault + `projects:
  customname:
    run:        ["dbt", "run", "--select", "{{ node }}"]
    seed:       ["dbt", "seed", "--select", "{{ node }}"]
    snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
    test:       ["dbt", "test", "--select", "{{ node }}"]
    build:      ["dbt", "build", "--select", "{{ node }}"]
    seed_build: ["dbt", "seed", "--select", "{{ node }}"]
    parse:      ["dbt", "parse"]
    compile:
      command:       ["dbt", "compile", "--profiles-dir", "/project", "--target-path=out"]
      manifest_path: "/project/out/manifest.json"
`,
			wantErr: "projects.customname.compile.command: names --target-path",
		},
		{
			name:    "parse names its own log path",
			yaml:    "default:\n  parse: [\"dbt\", \"parse\", \"--log-path\", \"logs\"]",
			wantErr: "default.parse: names --log-path, which keeps dbt from writing the rehearsal's debug log where the compile Job reads it",
		},
		{
			name:    "parse names its own file log level",
			yaml:    "default:\n  parse: [\"dbt\", \"parse\", \"--log-level-file=info\"]",
			wantErr: "default.parse: names --log-level-file, which keeps dbt from writing the rehearsal's debug log where the compile Job reads it",
		},
		{
			name:    "parse names its own file log size",
			yaml:    "default:\n  parse: [\"dbt\", \"parse\", \"--log-file-max-bytes\", \"1000\"]",
			wantErr: "default.parse: names --log-file-max-bytes, which keeps dbt from writing the rehearsal's debug log where the compile Job reads it",
		},
		{
			name:    "parse names its own parse cache path",
			yaml:    "default:\n  parse: [\"dbt\", \"parse\", \"--partial-parse-file-path\", \"/tmp/pp.msgpack\"]",
			wantErr: "default.parse: names --partial-parse-file-path, which keeps dbt from writing into the compile Job's scratch folder",
		},
		{
			name:    "parse names its own target path",
			yaml:    "default:\n  parse: [\"dbt\", \"parse\", \"--target-path\", \"out\"]",
			wantErr: "default.parse: names --target-path, which keeps dbt from writing into the compile Job's scratch folder",
		},
		{
			name:    "compile names its own log path",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\", \"--log-path\", \"logs\"]\n    manifest_path: \"/project/target/manifest.json\"",
			wantErr: "default.compile.command: names --log-path, which keeps dbt from writing into the compile Job's scratch folder",
		},
		{
			name:    "manifest_path sits in the pod's /tmp",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/tmp/manifest.json\"",
			wantErr: `default.compile.manifest_path: its directory "/tmp" is the root, or at or under a folder the pod of a run, seed build or empty run already mounts`,
		},
		{
			name:    "manifest_path sits at the root",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/manifest.json\"",
			wantErr: `default.compile.manifest_path: its directory "/" is the root, or at or under a folder the pod of a run, seed build or empty run already mounts`,
		},
		{
			name:    "manifest_path sits where the worker mounts the Secrets",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/continuo/secrets/warehouse/manifest.json\"",
			wantErr: `default.compile.manifest_path: its directory "/continuo/secrets/warehouse" is the root, or at or under a folder the pod of a run, seed build or empty run already mounts`,
		},
		{
			name:    "manifest_path sits where the worker mounts the pod token",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/continuo/pod-token/manifest.json\"",
			wantErr: `default.compile.manifest_path: its directory "/continuo/pod-token" is the root, or at or under a folder the pod of a run, seed build or empty run already mounts (/continuo-bin, /continuo/pod-token, /continuo/secrets, /continuo/telemetry, /dbt-logs, /empty-run, /shared, /tmp, /work)`,
		},
		{
			name:    "manifest_path sits in the telemetry folder",
			yaml:    "default:\n  compile:\n    command: [\"dbt\", \"compile\"]\n    manifest_path: \"/continuo/telemetry/manifest.json\"",
			wantErr: `default.compile.manifest_path: its directory "/continuo/telemetry" is the root, or at or under a folder the pod of a run, seed build or empty run already mounts`,
		},
		{
			name:    "run names its own target path",
			yaml:    "default:\n  run: [\"dbt\", \"run\", \"--target-path\", \"out\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.run: names --target-path, which sends what dbt writes outside the scratch folders of the Job's pod",
		},
		{
			name:    "seed_full_refresh names its own log path",
			yaml:    "default:\n  seed_full_refresh: [\"dbt\", \"seed\", \"--full-refresh\", \"--log-path=logs\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.seed_full_refresh: names --log-path, which sends what dbt writes outside the scratch folders of the Job's pod",
		},
		{
			name:    "run names its own file log level",
			yaml:    "default:\n  run: [\"dbt\", \"run\", \"--log-level-file\", \"info\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.run: names --log-level-file, which no node command may set, since continuo reads a task's queries from dbt's log file",
		},
		{
			name:    "seed names its own file log format",
			yaml:    "default:\n  seed: [\"dbt\", \"--log-format-file=text\", \"seed\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.seed: names --log-format-file, which no node command may set, since continuo reads a task's queries from dbt's log file",
		},
		{
			name:    "test names its own file log size",
			yaml:    "default:\n  test: [\"dbt\", \"test\", \"--log-file-max-bytes\", \"0\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.test: names --log-file-max-bytes, which no node command may set, since continuo reads a task's queries from dbt's log file",
		},
		{
			name:    "seed_build names its own file log level",
			yaml:    "default:\n  seed_build: [\"dbt\", \"seed\", \"--log-level-file=none\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.seed_build: names --log-level-file, which no node command may set, since continuo reads a task's queries from dbt's log file",
		},
		{
			name:    "seed_build names its own parse cache path",
			yaml:    "default:\n  seed_build: [\"dbt\", \"seed\", \"--partial-parse-file-path\", \"/tmp/pp.msgpack\", \"--select\", \"{{ node }}\"]",
			wantErr: "default.seed_build: names --partial-parse-file-path, which keeps dbt from reading the parse cache continuo puts in its target folder",
		},
		{
			name: "a project's test names its own target path",
			yaml: completeDefault + `projects:
  customname:
    run:        ["dbt", "run", "--select", "{{ node }}"]
    seed:       ["dbt", "seed", "--select", "{{ node }}"]
    snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
    test:       ["dbt", "test", "--select", "{{ node }}", "--target-path", "out"]
    build:      ["dbt", "build", "--select", "{{ node }}"]
    seed_build: ["dbt", "seed", "--select", "{{ node }}"]
    parse:      ["dbt", "parse"]
    compile:
      command:       ["dbt", "compile", "--profiles-dir", "/project"]
      manifest_path: "/project/target/manifest.json"
`,
			wantErr: "projects.customname.test: names --target-path",
		},
		{
			name:    "seed_build missing node placeholder",
			yaml:    "default:\n  seed_build: [\"dbt\", \"seed\", \"--schema\", \"{{ target_schema }}\"]",
			wantErr: "default.seed_build: missing required {{ node }} placeholder",
		},
		{
			name:    "incomplete default lists missing keys",
			yaml:    "default:\n  run: [\"dbt\", \"run\", \"--select\", \"{{ node }}\"]",
			wantErr: "default: incomplete command set, missing",
		},
		{
			name:    "empty project is incomplete",
			yaml:    completeDefault + "projects:\n  customname: {}",
			wantErr: "projects.customname: incomplete command set, missing",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, tt.yaml), testLogger())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

// A project may keep its target folder beside the folders where the worker
// itself mounts files: only those folders, and what lies under them, are
// refused.
func TestLoad_AManifestBesideTheWorkersFoldersIsAccepted(t *testing.T) {
	for _, dir := range []string{"/continuo", "/continuo/target", "/continuo/pod-token-target", "/project/continuo/secrets"} {
		_, err := Load(writeConfig(t, strings.ReplaceAll(completeDefault, "/project/target", dir)), testLogger())
		assert.NoError(t, err, dir)
	}
}

// dbt folds --vars/--target/--profile/--profiles-dir/--project-dir/
// --no-partial-parse into its partial-parse validity check. If a block's
// run/seed/snapshot/test/build/seed_build argv carries a parse-affecting
// flag the parse argv doesn't (or a different value for one), the compile
// rehearsal validates a context the runtime dispatch never reproduces —
// the rehearsal can pass while every dispatched node still full-parses.
func TestLoad_ParseContextFlagsMatchAcrossBlock(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--vars", "env:prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "--vars", "env:prod"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--vars", "env:prod"]
  test:       ["dbt", "test", "--select", "{{ node }}", "--vars", "env:prod"]
  build:      ["dbt", "build", "--select", "{{ node }}", "--vars", "env:prod"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "--vars", "env:prod"]
  parse:      ["dbt", "parse", "--vars", "env:prod"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "--vars", "env:prod"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.NoError(t, err)
}

func TestLoad_ParseContextFlagMissingFromParseFails(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--target", "prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.run")
	assert.Contains(t, err.Error(), "--target")
}

func TestLoad_ParseContextFlagValueMismatchFails(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--vars", "env:prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse", "--vars", "env:staging"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.run")
	assert.Contains(t, err.Error(), "--vars")
}

func TestLoad_NoPartialParseFlagOnlyOnOneOpFails(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}", "--no-partial-parse"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.build")
	assert.Contains(t, err.Error(), "--no-partial-parse")
}

// Every op and parse carry the same --vars, so only the compile check can refuse the block.
func TestLoad_RefusesARunOpWhoseParseFlagsDifferFromCompile(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--vars", "env:prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "--vars", "env:prod"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--vars", "env:prod"]
  test:       ["dbt", "test", "--select", "{{ node }}", "--vars", "env:prod"]
  build:      ["dbt", "build", "--select", "{{ node }}", "--vars", "env:prod"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "--vars", "env:prod"]
  parse:      ["dbt", "parse", "--vars", "env:prod"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.run")
	assert.Contains(t, err.Error(), "does not match default.compile.command")
}

// completeDefault's compile carries --profiles-dir /project and its run ops carry none.
func TestLoad_TreatsTheDefaultProfilesDirAsEqual(t *testing.T) {
	_, err := Load(writeConfig(t, completeDefault), testLogger())
	require.NoError(t, err)
}

// A profiles directory other than the image default is a parse-context flag like any other.
func TestLoad_RefusesACompileWithAnotherProfilesDir(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/profiles"]
    manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--profiles-dir")
	assert.Contains(t, err.Error(), "does not match default.compile.command")
}

// --project-dir /project names the image default like --profiles-dir /project, on either side.
func TestLoad_TreatsTheDefaultProjectDirAsEqual(t *testing.T) {
	_, err := Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--project-dir", "/project"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "--project-dir", "/project"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--project-dir", "/project"]
  test:       ["dbt", "test", "--select", "{{ node }}", "--project-dir", "/project"]
  build:      ["dbt", "build", "--select", "{{ node }}", "--project-dir", "/project"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "--project-dir", "/project"]
  parse:      ["dbt", "parse", "--project-dir", "/project"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.NoError(t, err)

	_, err = Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "--project-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.NoError(t, err)
}

// A side whose directory flag is dropped as the image default is named as that default.
func TestLoad_NamesADroppedDirectoryFlagAsTheImageDefault(t *testing.T) {
	_, err := Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/profiles"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `(--profiles-dir the image default (/project) vs --profiles-dir "/profiles")`)

	_, err = Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  test:       ["dbt", "test", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  build:      ["dbt", "build", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "--project-dir", "/srv/dbt"]
  parse:      ["dbt", "parse", "--project-dir", "/srv/dbt"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "--project-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `(--project-dir "/srv/dbt" vs --project-dir the image default (/project))`)
	assert.NotContains(t, err.Error(), "absent")
}

// dbt defines -t as the short form of --target: a block that spells the same
// target both ways passes the parse-context and the compile-context checks.
func TestLoad_TreatsTheShortTargetFlagAsTarget(t *testing.T) {
	_, err := Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "-t", "prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "-tprod"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--target=prod"]
  test:       ["dbt", "test", "--select", "{{ node }}", "-t", "prod"]
  build:      ["dbt", "build", "--select", "{{ node }}", "-t", "prod"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "-t", "prod"]
  parse:      ["dbt", "parse", "-t", "prod"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "--target", "prod"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.NoError(t, err)
}

// Spelled -t, a different target still refuses the block, in either check.
func TestLoad_RefusesADifferentTargetSpelledShort(t *testing.T) {
	_, err := Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "-t", "dev"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "-t", "prod"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "-t", "prod"]
  test:       ["dbt", "test", "--select", "{{ node }}", "-t", "prod"]
  build:      ["dbt", "build", "--select", "{{ node }}", "-t", "prod"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "-t", "prod"]
  parse:      ["dbt", "parse", "--target", "prod"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "--target", "prod"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "default.run")
	assert.Contains(t, err.Error(), `(--target "dev" vs --target "prod")`)
	assert.Contains(t, err.Error(), "does not match default.parse")

	_, err = Load(writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}", "-t", "prod"]
  seed:       ["dbt", "seed", "--select", "{{ node }}", "-t", "prod"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "-t", "prod"]
  test:       ["dbt", "test", "--select", "{{ node }}", "-t", "prod"]
  build:      ["dbt", "build", "--select", "{{ node }}", "-t", "prod"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}", "-t", "prod"]
  parse:      ["dbt", "parse", "-t", "prod"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project", "-t", "dev"]
    manifest_path: "/project/target/manifest.json"
`), testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `(--target "prod" vs --target "dev")`)
	assert.Contains(t, err.Error(), "does not match default.compile.command")
}

// dbt reads "-t=prod" as the target "=prod", not "prod".
func TestParseContextFlags_ReadsTheShortTargetFlagAsDbtDoes(t *testing.T) {
	for _, tc := range []struct {
		argv []string
		want map[string]string
	}{
		{[]string{"dbt", "run", "-t", "prod"}, map[string]string{"--target": "prod"}},
		{[]string{"dbt", "run", "-tprod"}, map[string]string{"--target": "prod"}},
		{[]string{"dbt", "run", "-t=prod"}, map[string]string{"--target": "=prod"}},
		{[]string{"dbt", "run", "--target", "dev", "-t", "prod"}, map[string]string{"--target": "prod"}},
		{[]string{"dbt", "run", "-t", "{{ node }}"}, map[string]string{}},
	} {
		assert.Equal(t, tc.want, parseContextFlags(tc.argv), "argv %v", tc.argv)
	}
}

// The refusal covers every project block, not only the default one.
func TestLoad_RefusesAProjectRunOpWhoseParseFlagsDifferFromCompile(t *testing.T) {
	path := writeConfig(t, completeDefault+`
projects:
  service-1:
    run:        ["dbt", "run", "--select", "{{ node }}", "--target", "prod"]
    seed:       ["dbt", "seed", "--select", "{{ node }}", "--target", "prod"]
    snapshot:   ["dbt", "snapshot", "--select", "{{ node }}", "--target", "prod"]
    test:       ["dbt", "test", "--select", "{{ node }}", "--target", "prod"]
    build:      ["dbt", "build", "--select", "{{ node }}", "--target", "prod"]
    seed_build: ["dbt", "seed", "--select", "{{ node }}", "--target", "prod"]
    parse:      ["dbt", "parse", "--target", "prod"]
    compile:
      command:       ["dbt", "compile", "--profiles-dir", "/project"]
      manifest_path: "/project/target/manifest.json"
`)
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "projects.service-1.run")
	assert.Contains(t, err.Error(), "does not match projects.service-1.compile.command")
}

// Regression: builtinDefault() and both shipped dbt-commands.yaml files must
// keep run/seed/snapshot/test/build/seed_build's parse-affecting flags in
// sync with parse's. builtinDefault() itself is never routed through
// validate() (Load("") and Defaults() construct a Resolver directly), so it
// is checked explicitly here, mirroring TestBuiltinDefault_IsComplete.
func TestParseContextValidation_BuiltinAndShippedConfigsPass(t *testing.T) {
	require.NoError(t, validateParseContext("default", builtinDefault()),
		"built-in default must define matching parse-context flags across the block")
	require.NoError(t, validateCompileContext("default", builtinDefault()),
		"built-in default must parse its run commands like its compile command")

	for _, shipped := range []string{
		filepath.Join("..", "..", "..", "config", "dbt-commands.yaml"),
		filepath.Join("..", "..", "..", "deploy", "continuo", "files", "dbt-commands.yaml"),
	} {
		_, err := Load(shipped, testLogger())
		require.NoErrorf(t, err, "shipped config %s must load", shipped)
	}
}

// A field this build doesn't recognize (e.g. a newer chart's dbt-commands.yaml
// carrying an operation key an older rolling-deploy binary predates) must not
// crash-loop execution-controller: Load warns and proceeds with the field dropped.
func TestLoad_UnknownFieldWarnsAndLoads(t *testing.T) {
	path := writeConfig(t, `
default:
  run:        ["dbt", "run", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--select", "{{ node }}"]
  parse:      ["dbt", "parse"]
  future_key: ["not yet understood by this build"]
  compile:
    command:       ["dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
`)
	logger, buf := captureLogger()
	r, err := Load(path, logger)
	require.NoError(t, err)
	require.NotNil(t, r)
	assert.Equal(t, []string{"dbt", "run", "--select", "orders"},
		mustNodeCommand(t, r, "any-project", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders"))
	assert.Contains(t, buf.String(), "future_key", "warning must name the unknown field")
}

func TestLoad_MalformedYAMLStillFatalEvenWithUnknownFieldTolerance(t *testing.T) {
	path := writeConfig(t, "default: [not a map")
	_, err := Load(path, testLogger())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse dbt commands config")
}

// A block written before full_refresh existed has every required key but no
// full_refresh; it must still load so an operator's own ConfigMap boots.
func TestLoad_BlockWithoutFullRefreshLoads(t *testing.T) {
	r := loadYAML(t, fullRefreshYAML)
	assert.Equal(t, []string{"legacy-dbt", "run", "orders"},
		mustNodeCommand(t, r, "legacy", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders"))
}

func TestLoad_FullRefreshTemplateIsValidated(t *testing.T) {
	cases := map[string]string{
		"missing node placeholder": `full_refresh: ["dbt", "run", "--full-refresh"]`,
		"unknown placeholder":      `full_refresh: ["dbt", "run", "--select", "{{ node }}", "{{ target_schema }}"]`,
		"empty":                    `full_refresh: []`,
		"parse-context mismatch":   `full_refresh: ["dbt", "run", "--full-refresh", "--target", "x", "--select", "{{ node }}"]`,
	}
	for name, line := range cases {
		t.Run(name, func(t *testing.T) {
			body := completeDefault + "  " + line + "\n"
			p := filepath.Join(t.TempDir(), "c.yaml")
			require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
			_, err := Load(p, testLogger())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "default.full_refresh")
		})
	}
}

// TestLoad_SeedFullRefreshTemplateIsValidated mirrors
// TestLoad_FullRefreshTemplateIsValidated for the seed_full_refresh key: it is
// optional, but a present template still passes the same per-template checks
// (non-empty argv, required/allowed placeholders, parse-context match).
func TestLoad_SeedFullRefreshTemplateIsValidated(t *testing.T) {
	cases := map[string]string{
		"missing node placeholder": `seed_full_refresh: ["dbt", "seed", "--full-refresh"]`,
		"unknown placeholder":      `seed_full_refresh: ["dbt", "seed", "--select", "{{ node }}", "{{ target_schema }}"]`,
		"empty":                    `seed_full_refresh: []`,
		"parse-context mismatch":   `seed_full_refresh: ["dbt", "seed", "--full-refresh", "--target", "x", "--select", "{{ node }}"]`,
	}
	for name, line := range cases {
		t.Run(name, func(t *testing.T) {
			body := completeDefault + "  " + line + "\n"
			p := filepath.Join(t.TempDir(), "c.yaml")
			require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
			_, err := Load(p, testLogger())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "default.seed_full_refresh")
		})
	}
}
