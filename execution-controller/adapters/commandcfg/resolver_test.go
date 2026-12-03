package commandcfg

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mustNodeCommand resolves a node command that the test expects to succeed.
func mustNodeCommand(t *testing.T, r *Resolver, project string, op pkg_model.Operation, nt pkg_model.NodeType, node string) []string {
	t.Helper()
	argv, err := r.NodeCommand(project, op, nt, node)
	if err != nil {
		t.Fatalf("NodeCommand(%s, %q, %s, %s): %v", project, op, nt, node, err)
	}
	return argv
}

// loadYAML loads a Resolver from inline YAML via a temp file.
func loadYAML(t *testing.T, body string) *Resolver {
	t.Helper()
	p := filepath.Join(t.TempDir(), "dbt-commands.yaml")
	require.NoError(t, os.WriteFile(p, []byte(body), 0o600))
	r, err := Load(p, testLogger())
	require.NoError(t, err)
	return r
}

func TestBuiltinDefault_IsComplete(t *testing.T) {
	d := builtinDefault()
	require.Empty(t, d.missingKeys(), "built-in default must define every key")
	require.NoError(t, validateOpSet("default", d), "built-in default must pass per-template validation")
}

func TestDefaults_NodeCommand_MatchesPkgNodeType(t *testing.T) {
	r := Defaults()
	for _, nt := range []pkg_model.NodeType{
		pkg_model.NodeTypeDbtModel, pkg_model.NodeTypeDbtSeed, pkg_model.NodeTypeDbtSnapshot,
	} {
		assert.Equal(t, nt.Command("orders"), mustNodeCommand(t, r, "any-project", pkg_model.OperationRun, nt, "orders"),
			"built-in default for %s must delegate to pkg NodeType.Command", nt)
	}
}

func TestDefaults_TestAndBuildOperations(t *testing.T) {
	r := Defaults()
	assert.Equal(t, []string{"dbt", "test", "--select", "orders"},
		mustNodeCommand(t, r, "svc_a", pkg_model.OperationTest, pkg_model.NodeTypeDbtModel, "orders"))
	assert.Equal(t, []string{"dbt", "build", "--select", "orders"},
		mustNodeCommand(t, r, "svc_a", pkg_model.OperationBuild, pkg_model.NodeTypeDbtSeed, "orders"),
		"build is node-agnostic")
}

func TestDefaults_SeedBuildCommand(t *testing.T) {
	r := Defaults()
	assert.Equal(t, []string{"dbt", "seed", "--select", "fx"},
		r.SeedBuildCommand("any-project", "fx", "_candidate_rel1"),
		"built-in seed_build equals seed; schema routed via DBT_TARGET_SCHEMA env")
}

func TestDefaults_CompileCommand(t *testing.T) {
	assert.Equal(t, []string{"dbt", "compile", "--profiles-dir", "/project"}, Defaults().CompileCommand("any-project"))
	assert.Equal(t, "/project/target/partial_parse.msgpack", Defaults().PartialParsePath("any-project"),
		"the parse cache lives in the directory of the default manifest_path")
}

func TestParseCommand_DefaultAndOverride(t *testing.T) {
	r := Defaults()
	// No --profiles-dir: the built-in parse argv must carry the same
	// parse-affecting flags as run/seed/snapshot/test/build/seed_build (none),
	// per validateParseContext.
	assert.Equal(t, []string{"dbt", "parse"}, r.ParseCommand("any-project"))
}

func TestPartialParsePath_DefaultsToManifestSibling(t *testing.T) {
	r := Defaults()
	// builtin manifest_path is /project/target/manifest.json
	assert.Equal(t, "/project/target/partial_parse.msgpack", r.PartialParsePath("any-project"))
}

// loadTestConfig loads a Resolver from inline YAML via a temp file.
func loadTestConfig(t *testing.T, content string) *Resolver {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dbt-commands.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	r, err := Load(path, slog.New(slog.NewTextHandler(os.Stderr, nil)))
	require.NoError(t, err)
	return r
}

// precedenceYAML is a complete config: a complete default plus a complete
// "customname" override, so it satisfies the completeness contract.
const precedenceYAML = `
default:
  run:        ["default-dbt", "run", "--select", "{{ node }}"]
  seed:       ["default-dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["default-dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["default-dbt", "test", "--select", "{{ node }}"]
  build:      ["default-dbt", "build", "--select", "{{ node }}"]
  seed_build: ["default-dbt", "seed", "--select", "{{ node }}"]
  parse:      ["default-dbt", "parse"]
  compile:
    command:       ["default-dbt", "compile", "--profiles-dir", "/project"]
    manifest_path: "/project/target/manifest.json"
projects:
  customname:
    run:        ["customname-dbt", "run", "--select", "{{ node }}"]
    seed:       ["customname-dbt", "seed", "--select", "{{ node }}"]
    snapshot:   ["customname-dbt", "snapshot", "--select", "{{ node }}"]
    test:       ["customname-dbt", "test", "--select", "{{ node }}"]
    build:      ["customname-dbt", "build", "--select", "{{ node }}"]
    seed_build: ["customname-dbt", "seed", "--select", "{{ node }}", "--schema", "{{ target_schema }}"]
    parse:      ["customname-dbt", "parse"]
    compile:
      command:       ["customname-dbt", "compile", "--profiles-dir", "/project"]
      manifest_path: "/project/out/manifest.json"
`

func TestResolver_ProjectOverrideBeatsDefault(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	assert.Equal(t, []string{"customname-dbt", "run", "--select", "orders"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders"))
	assert.Equal(t, []string{"default-dbt", "run", "--select", "orders"},
		mustNodeCommand(t, r, "other-project", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders"),
		"project not in projects: falls to default")
}

func TestResolver_ProjectUsesOwnSeedAndTest(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	assert.Equal(t, []string{"customname-dbt", "seed", "--select", "fx"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationRun, pkg_model.NodeTypeDbtSeed, "fx"),
		"a complete override uses its own seed, never a fallthrough")
	assert.Equal(t, []string{"customname-dbt", "test", "--select", "fx"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationTest, pkg_model.NodeTypeDbtModel, "fx"))
}

func TestResolver_SeedBuildTemplate_SubstitutesTargetSchema(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	assert.Equal(t,
		[]string{"customname-dbt", "seed", "--select", "fx", "--schema", "_candidate_rel1"},
		r.SeedBuildCommand("customname", "fx", "_candidate_rel1"))
}

func TestResolver_SeedBuildFromDefault(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	assert.Equal(t, []string{"default-dbt", "seed", "--select", "fx"},
		r.SeedBuildCommand("other-project", "fx", "_candidate_rel1"),
		"project not in projects: seed_build resolves from the complete default")
}

func TestResolver_Compile(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	assert.Equal(t, []string{"customname-dbt", "compile", "--profiles-dir", "/project"}, r.CompileCommand("customname"))
	assert.Equal(t, "/project/out/partial_parse.msgpack", r.PartialParsePath("customname"))

	assert.Equal(t, []string{"default-dbt", "compile", "--profiles-dir", "/project"}, r.CompileCommand("other-project"),
		"project not in projects: compile resolves from the complete default")
	assert.Equal(t, "/project/target/partial_parse.msgpack", r.PartialParsePath("other-project"))
}

func TestResolver_SubstitutionInsideElementAndRepeated(t *testing.T) {
	r := loadTestConfig(t, `
default:
  run:        ["customname-dbt", "run", "--select", "model:{{node}}", "--log-prefix", "{{ node }}-{{ node }}"]
  seed:       ["customname-dbt", "seed", "--select", "{{ node }}"]
  snapshot:   ["customname-dbt", "snapshot", "--select", "{{ node }}"]
  test:       ["customname-dbt", "test", "--select", "{{ node }}"]
  build:      ["customname-dbt", "build", "--select", "{{ node }}"]
  seed_build: ["customname-dbt", "seed", "--select", "{{ node }}"]
  parse:      ["customname-dbt", "parse"]
  compile:
    command:       ["customname-dbt", "compile"]
    manifest_path: "/p/m.json"
`)
	assert.Equal(t,
		[]string{"customname-dbt", "run", "--select", "model:orders", "--log-prefix", "orders-orders"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders"),
		"tokens inside elements, without inner spaces, and repeated all substitute")
}

func TestResolver_TemplateNotMutatedAcrossCalls(t *testing.T) {
	r := loadTestConfig(t, precedenceYAML)
	first := mustNodeCommand(t, r, "customname", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "orders")
	second := mustNodeCommand(t, r, "customname", pkg_model.OperationRun, pkg_model.NodeTypeDbtModel, "users")
	assert.Equal(t, []string{"customname-dbt", "run", "--select", "orders"}, first)
	assert.Equal(t, []string{"customname-dbt", "run", "--select", "users"}, second)
}

const fullRefreshYAML = `
default:
  run:               ["dbt", "run", "--select", "{{ node }}"]
  seed:              ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:          ["dbt", "snapshot", "--select", "{{ node }}"]
  test:              ["dbt", "test", "--select", "{{ node }}"]
  build:             ["dbt", "build", "--select", "{{ node }}"]
  seed_build:        ["dbt", "seed", "--select", "{{ node }}"]
  full_refresh:      ["dbt", "run", "--full-refresh", "--select", "{{ node }}"]
  seed_full_refresh: ["dbt", "seed", "--full-refresh", "--select", "{{ node }}"]
  parse:             ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile"]
    manifest_path: "/project/target/manifest.json"
projects:
  customname:
    run:               ["customname-dbt", "run-model", "{{ node }}"]
    seed:              ["customname-dbt", "load-seed", "{{ node }}"]
    snapshot:          ["customname-dbt", "capture-snapshot", "{{ node }}"]
    test:              ["customname-dbt", "test-model", "{{ node }}"]
    build:             ["customname-dbt", "build-model", "{{ node }}"]
    seed_build:        ["customname-dbt", "load-seed", "{{ node }}"]
    full_refresh:      ["customname-dbt", "rebuild-model", "{{ node }}"]
    seed_full_refresh: ["customname-dbt", "reload-seed", "{{ node }}"]
    parse:             ["customname-dbt", "parse-project"]
    compile:
      command:       ["customname-dbt", "compile-project"]
      manifest_path: "/project/target/manifest.json"
  legacy:
    run:        ["legacy-dbt", "run", "{{ node }}"]
    seed:       ["legacy-dbt", "seed", "{{ node }}"]
    snapshot:   ["legacy-dbt", "snapshot", "{{ node }}"]
    test:       ["legacy-dbt", "test", "{{ node }}"]
    build:      ["legacy-dbt", "build", "{{ node }}"]
    seed_build: ["legacy-dbt", "seed", "{{ node }}"]
    parse:      ["legacy-dbt", "parse"]
    compile:
      command:       ["legacy-dbt", "compile"]
      manifest_path: "/project/target/manifest.json"
`

func TestNodeCommand_FullRefresh(t *testing.T) {
	r := loadYAML(t, fullRefreshYAML)

	assert.Equal(t, []string{"dbt", "run", "--full-refresh", "--select", "orders"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtModel, "orders"),
		"a project without an override uses the default full_refresh")
	assert.Equal(t, []string{"customname-dbt", "rebuild-model", "orders"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtModel, "orders"))
	assert.Equal(t, []string{"customname-dbt", "reload-seed", "fx"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtSeed, "fx"),
		"a seed full refresh resolves to the customname block's own seed_full_refresh, not its seed")
	assert.Equal(t, []string{"customname-dbt", "load-seed", "fx"},
		mustNodeCommand(t, r, "customname", pkg_model.OperationRun, pkg_model.NodeTypeDbtSeed, "fx"),
		"an ordinary seed run resolves to the plain seed command")
}

func TestNodeCommand_FullRefresh_ProjectBlockWithoutKeyIsPermanent(t *testing.T) {
	r := loadYAML(t, fullRefreshYAML)
	_, err := r.NodeCommand("legacy", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtModel, "orders")
	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Contains(t, err.Error(), "projects.legacy defines no full_refresh command",
		"must not fall through to the default block's plain dbt")
}

// TestNodeCommand_SeedFullRefresh_LegacyBlockWithoutKeyIsPermanent is the P2
// regression test: a legacy operator block with every required key but no
// seed_full_refresh must fail a seed full-refresh with ErrPermanent naming the
// block and the missing key — never silently reuse the plain seed command
// (which would record a full_refresh operation while only doing a plain
// reload).
func TestNodeCommand_SeedFullRefresh_LegacyBlockWithoutKeyIsPermanent(t *testing.T) {
	r := loadYAML(t, fullRefreshYAML)
	_, err := r.NodeCommand("legacy", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtSeed, "fx")
	require.Error(t, err)
	assert.ErrorIs(t, err, pkgevents.ErrPermanent)
	assert.Contains(t, err.Error(), "projects.legacy defines no seed_full_refresh command",
		"must not fall back to the legacy block's plain seed command, and must not fall through to the default block")
}

func TestNodeCommand_FullRefresh_UnsupportedNodeTypeIsPermanent(t *testing.T) {
	r := Defaults()
	for _, nt := range []pkg_model.NodeType{pkg_model.NodeTypeDbtSnapshot, pkg_model.NodeTypeDbtTest, pkg_model.NodeTypePythonNode} {
		_, err := r.NodeCommand("svc", pkg_model.OperationFullRefresh, nt, "x")
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, "node type %s", nt)
	}
}

// An unknown-external node is a table nothing builds, so no operation has a command for
// it. The refusal is permanent, since no retry can supply a command, and it is
// an invalid node type, which is the reason the attempt's failure report gives.
func TestResolver_NodeCommandRefusesAnUnknownExternalNode(t *testing.T) {
	r := Defaults()
	for _, op := range []pkg_model.Operation{
		pkg_model.OperationRun, pkg_model.OperationTest, pkg_model.OperationBuild, pkg_model.OperationFullRefresh,
	} {
		argv, err := r.NodeCommand("svc", op, pkg_model.NodeTypeUnknownExternal, "orders")
		assert.Nil(t, argv, "operation %s", op)
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, "operation %s", op)
		assert.ErrorIs(t, err, deploy.ErrInvalidNodeType, "operation %s", op)
		assert.ErrorContains(t, err, "has no command", "operation %s", op)
	}
}

// TestNodeCommand_FullRefresh_CoversExactlyTheContractSet pins the resolver to
// the contract's full_refresh flags: every node type that supports a full
// refresh resolves to a command in the built-in block, and every other type is
// rejected permanently.
func TestNodeCommand_FullRefresh_CoversExactlyTheContractSet(t *testing.T) {
	r := Defaults()
	for _, nt := range pkg_model.NodeTypes() {
		argv, err := r.NodeCommand("svc", pkg_model.OperationFullRefresh, nt, "x")
		if nt.SupportsFullRefresh() {
			require.NoError(t, err, "node type %s supports a full refresh but has no command", nt)
			assert.NotEmpty(t, argv, "node type %s", nt)
			continue
		}
		assert.ErrorIs(t, err, pkgevents.ErrPermanent, "node type %s", nt)
		if nt.IsExternal() {
			// An unknown-external node has no command for any operation, so its refusal
			// names that rather than the full refresh; see
			// TestResolver_NodeCommandRefusesAnUnknownExternalNode.
			continue
		}
		assert.Contains(t, err.Error(), "full refresh is not supported", "node type %s", nt)
	}
}

func TestBuiltinDefault_FullRefreshAndSeed(t *testing.T) {
	r := Defaults()
	assert.Equal(t, []string{"dbt", "run", "--full-refresh", "--select", "orders"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtModel, "orders"))
	assert.Equal(t, []string{"dbt", "seed", "--select", "fx"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationRun, pkg_model.NodeTypeDbtSeed, "fx"),
		"an ordinary seed run is the plain seed command")
	assert.Equal(t, []string{"dbt", "seed", "--full-refresh", "--select", "fx"},
		mustNodeCommand(t, r, "svc", pkg_model.OperationFullRefresh, pkg_model.NodeTypeDbtSeed, "fx"),
		"an explicit seed full refresh resolves to seed_full_refresh")
}

// financeYAML overrides finance with a block that defines full_refresh but no
// seed_full_refresh, under a default that defines both.
const financeYAML = `
default:
  run:               ["dbt", "run", "--select", "{{ node }}"]
  seed:              ["dbt", "seed", "--select", "{{ node }}"]
  snapshot:          ["dbt", "snapshot", "--select", "{{ node }}"]
  test:              ["dbt", "test", "--select", "{{ node }}"]
  build:             ["dbt", "build", "--select", "{{ node }}"]
  seed_build:        ["dbt", "seed", "--select", "{{ node }}"]
  full_refresh:      ["dbt", "run", "--full-refresh", "--select", "{{ node }}"]
  seed_full_refresh: ["dbt", "seed", "--full-refresh", "--select", "{{ node }}"]
  parse:             ["dbt", "parse"]
  compile:
    command:       ["dbt", "compile"]
    manifest_path: "/project/target/manifest.json"
projects:
  finance:
    run:          ["finance-dbt", "run", "{{ node }}"]
    seed:         ["finance-dbt", "seed", "{{ node }}"]
    snapshot:     ["finance-dbt", "snapshot", "{{ node }}"]
    test:         ["finance-dbt", "test", "{{ node }}"]
    build:        ["finance-dbt", "build", "{{ node }}"]
    seed_build:   ["finance-dbt", "seed", "{{ node }}"]
    full_refresh: ["finance-dbt", "run", "--full-refresh", "{{ node }}"]
    parse:        ["finance-dbt", "parse"]
    compile:
      command:       ["finance-dbt", "compile"]
      manifest_path: "/project/target/manifest.json"
`

// FullRefreshBlock names the block that governs a project, its override when
// it has one, else the default, and whether that block defines the full
// refresh command of the node type; an override never borrows the default's.
func TestResolver_FullRefreshBlock(t *testing.T) {
	r := loadYAML(t, financeYAML)
	for _, nt := range []pkg_model.NodeType{pkg_model.NodeTypeDbtSeed, pkg_model.NodeTypeDbtModel} {
		block, defined := r.FullRefreshBlock("payments", nt)
		assert.Equal(t, "default", block, "%s", nt)
		assert.True(t, defined, "%s", nt)
	}
	block, defined := r.FullRefreshBlock("finance", pkg_model.NodeTypeDbtSeed)
	assert.Equal(t, "projects.finance", block)
	assert.False(t, defined, "the override defines no seed_full_refresh")
	block, defined = r.FullRefreshBlock("finance", pkg_model.NodeTypeDbtModel)
	assert.Equal(t, "projects.finance", block)
	assert.True(t, defined)
	_, defined = r.FullRefreshBlock("payments", pkg_model.NodeTypeDbtSnapshot)
	assert.False(t, defined, "a node type that cannot be full-refreshed has no full refresh command")
}
