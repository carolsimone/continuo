package recipes

import (
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	pkg_model "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newDialectTestBuilder builds a Builder whose resolver is loaded from the
// given dbt-commands.yaml content. An empty yaml means "no config file", which
// resolves every command to the built-in plain-dbt default.
func newDialectTestBuilder(t *testing.T, yaml string) *Builder {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	path := ""
	if yaml != "" {
		path = filepath.Join(t.TempDir(), "dbt-commands.yaml")
		require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))
	}
	resolver, err := commandcfg.Load(path, logger)
	require.NoError(t, err)
	return New(resolver, Timeouts{Machine: time.Hour, Start: 15 * time.Minute, Leg: 30 * time.Minute}, "postgres")
}

// dialectTask is the dispatch of a run of the node table of project, with op.
func dialectTask(project, table string, nodeType pkg_model.NodeType, op pkg_model.Operation) deploy.JobSpec {
	return deploy.JobSpec{JobName: "j-" + project + "-" + table, ProjectName: project, TableName: table,
		NodeType: string(nodeType), ImageTag: "v1", Operation: string(op), TimeoutSeconds: 3600}
}

// customNameDialectYAML is a complete dialect config: a complete plain-dbt default
// plus a complete "customname" override whose run/seed_build/compile the tests assert.
const customNameDialectYAML = `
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
      command: ["customname-dbt", "compile", "--profiles-dir", "/project"]
      manifest_path: "/project/out dir/manifest.json"
`

func TestTaskRecipe_UsesProjectDialect(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, customNameDialectYAML)
	plan, err := b.TaskRecipe(dialectTask("customname", "orders", pkg_model.NodeTypeDbtModel, pkg_model.OperationRun))
	require.NoError(t, err)
	assert.Equal(t, maskedCommand("customname-dbt", "run", "--select", "orders"), plan.Recipe.Main().Command)
}

func TestTaskRecipe_UnknownProjectUsesBuiltin(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, customNameDialectYAML)
	plan, err := b.TaskRecipe(dialectTask("service-1", "orders", pkg_model.NodeTypeDbtModel, pkg_model.OperationRun))
	require.NoError(t, err)
	assert.Equal(t, maskedCommand("dbt", "run", "--select", "orders"), plan.Recipe.Main().Command)
}

func TestSeedBuildPod_UsesSeedBuildTemplate_AndKeepsEnv(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, customNameDialectYAML)
	main := legRecipeOf(t, b, seedBuildLeg, legParams{
		JobName: "j3", ReleaseID: "rel1", NodeID: "customname.fx", ProjectName: "customname",
		TableName: "fx", NodeType: pkg_model.NodeTypeDbtSeed, ImageTag: "v1",
		CandidateSchema: "_candidate_rel1",
	}).Main()
	assert.Equal(t,
		maskedCommand("/continuo-bin/continuo-dbt", "--workdir=/work", "--empty-seed=postgres", "--",
			"customname-dbt", "seed", "--select", "fx", "--schema", "_candidate_rel1"),
		main.Command, "continuo-dbt runs the project's own seed_build command with no rows")
	assert.Equal(t, "_candidate_rel1", envOf(main, "DBT_TARGET_SCHEMA"),
		"DBT_TARGET_SCHEMA stays injected even with a seed_build template")
}

// The compile container runs the project's own compile command as it is,
// through continuo-dbt under mask: no shell reads it, so a manifest path with a space
// needs no quoting, and dbt writes the manifest into the scratch folder
// whatever manifest_path says, where continuo-dbt reads it.
func TestCompilePod_RunsTheProjectsCompileCommand(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, customNameDialectYAML)
	spec := legRecipeOf(t, b, compileLeg, legParams{
		JobName: "j4", ReleaseID: "rel1", NodeID: "customname", ProjectName: "customname",
		ImageTag: "v1", ManifestS3URI: "s3://b/tenants/default/projects/customname/rel1/manifest.json",
	})
	compile := containerNamed(t, spec, "compile")
	assert.Equal(t, slices.Concat(maskedCommand("/continuo-bin/continuo-dbt"), archiveSteps,
		[]string{"--", "customname-dbt", "compile", "--profiles-dir", "/project"}), compile.Command)
	assert.Equal(t, "/compile-target", envOf(compile, "DBT_TARGET_PATH"))
	assert.Contains(t, compile.Command, "--manifest=/compile-target/manifest.json")
}

func TestTaskRecipe_TestOperation_RunsDbtTest(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, "")
	plan, err := b.TaskRecipe(dialectTask("service-1", "orders", pkg_model.NodeTypeDbtModel, pkg_model.OperationTest))
	require.NoError(t, err)
	assert.Equal(t, maskedCommand("dbt", "test", "--select", "orders"), plan.Recipe.Main().Command)
}

func TestCompilePod_DefaultsToThePlainDbtCompile(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, "")
	spec := legRecipeOf(t, b, compileLeg, legParams{
		JobName: "j5", ReleaseID: "rel1", NodeID: "svc", ProjectName: "svc",
		ImageTag: "v1", ManifestS3URI: "s3://b/tenants/default/projects/svc/rel1/manifest.json",
	})
	command := containerNamed(t, spec, "compile").Command
	// Past mask's separator, then past continuo-dbt's.
	command = command[slices.Index(command, "--")+1:]
	assert.Equal(t, []string{"dbt", "compile", "--profiles-dir", "/project"}, command[slices.Index(command, "--")+1:],
		"continuo-dbt runs the plain dbt compile")
}

func TestTaskRecipe_FullRefresh_UsesProjectTemplate(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, "")
	plan, err := b.TaskRecipe(dialectTask("service-1", "orders", pkg_model.NodeTypeDbtModel, pkg_model.OperationFullRefresh))
	require.NoError(t, err)
	assert.Equal(t, maskedCommand("dbt", "run", "--full-refresh", "--select", "orders"), plan.Recipe.Main().Command)
}

// A seed full refresh against a block that has no seed_full_refresh —
// customNameDialectYAML's customname override defines every required key but
// neither full_refresh nor seed_full_refresh — is refused permanently and
// writes no recipe. It never silently falls back to the block's plain seed
// command.
func TestTaskRecipe_FullRefresh_MissingKeyIsPermanentAndWritesNoRecipe(t *testing.T) {
	t.Setenv("DOCKERHUB_USERNAME", "")
	b := newDialectTestBuilder(t, customNameDialectYAML) // its customname block has no seed_full_refresh
	plan, err := b.TaskRecipe(dialectTask("customname", "fx", pkg_model.NodeTypeDbtSeed, pkg_model.OperationFullRefresh))
	require.Error(t, err)
	assert.ErrorIs(t, err, events.ErrPermanent)
	assert.Contains(t, err.Error(), "projects.customname defines no seed_full_refresh command")
	assert.Empty(t, plan.Recipe.Containers)
}
