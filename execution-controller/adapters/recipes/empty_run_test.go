package recipes

import (
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/carolsimone/continuo/execution-controller/adapters/commandcfg"
	"github.com/carolsimone/continuo/execution-controller/domain/deploy"
	"github.com/carolsimone/continuo/execution-controller/domain/model"
	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	pkgevents "github.com/carolsimone/continuo/pkg/events"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// emptyRunOf is the recipe of the validation spec asks for.
func emptyRunOf(t *testing.T, spec deploy.ValidationJobSpec) recipe.Recipe {
	t.Helper()
	plan, err := goldenBuilder().LegRecipe(model.ModeValidation, spec)
	require.NoError(t, err)
	return plan.Recipe
}

// The Job that builds a dbt model's empty table has three steps: continuo's
// runtime turns the node's compiled SQL into a select that returns no row, with
// no login; the project's own dbt runs the project's own run command in the
// team's image, under continuo-dbt, with the candidate schema as its target;
// and the runtime reads the new table's columns, and for a model compares them
// with the columns of the SQL dbt ran. A snapshot's Job also copies
// production's table, empty, before dbt runs, so the snapshot adds to it.
func TestAnEmptyRunBuildsTheNodeWithTheProjectsOwnDbt(t *testing.T) {
	r := emptyRunOf(t, goldenEmptyRun(t))
	assert.Equal(t, []string{recipe.MaskSetupContainer, "empty-sql", "dbt-empty-run", "dbt-job"}, containerNames(r.Containers))

	sql := containerNamed(t, r, "empty-sql")
	assert.True(t, sql.RunsEmptySQL())
	assert.Equal(t, testValidationImage(), sql.Image)
	assert.Equal(t, map[string]string{
		"VALIDATION_OP": "write_empty_sql", "NODE_ID": "sales.analytics.fct_orders", "TABLE_NAME": "fct_orders",
		"DBT_TARGET_SCHEMA": "_candidate_e2e_rel_669e6eb5", "CANDIDATE_SQL_PATH": "/candidate/compiled.sql",
		"CANDIDATE_TABLES": `[["analytics","stg_orders"]]`, "EMPTY_SQL_PATH": "/empty-run/node.sql",
	}, envMap(sql.Env))
	assert.Equal(t, []string{"candidate /candidate ro", "empty-run /empty-run"}, mountsOf(sql))

	dbt := containerNamed(t, r, "dbt-empty-run")
	assert.Equal(t, []string{maskPath, "--", continuoDbtPath, "--workdir=/work", "--empty-run=/empty-run/node.sql",
		"--node=model.sales.orders_fact", "--node-file=models/marts/orders_fact.sql", "--",
		"dbt", "run", "--select", "orders_fact"}, dbt.Command)
	assert.Contains(t, dbt.Image, "@"+goldenEmptyRun(t).ImageDigest, "the release's image, by its digest")
	assert.Equal(t, recipe.ProfileBase, dbt.Profile)
	assert.Equal(t, []recipe.Role{warehouseRole}, dbt.Roles)
	assert.Equal(t, "_candidate_e2e_rel_669e6eb5", envOf(dbt, "DBT_TARGET_SCHEMA"))
	m, mounted := mountAt(dbt, "/empty-run")
	assert.True(t, mounted && m.ReadOnly, "dbt reads the SQL and cannot change it")
	assert.False(t, mountsScratch(dbt, candidateScratch), "dbt never sees the compiled SQL with production's names")

	read := r.Main()
	assert.Equal(t, append([]string{maskPath, "--"}, recipe.ValidationCommand()...), read.Command)
	assert.Equal(t, testValidationImage(), read.Image)
	assert.Equal(t, map[string]string{
		"VALIDATION_OP": "read_columns", "NODE_ID": "sales.analytics.fct_orders", "TABLE_NAME": "fct_orders",
		"DBT_TARGET_SCHEMA": "_candidate_e2e_rel_669e6eb5", "EMPTY_SQL_PATH": "/empty-run/node.sql",
	}, envMap(read.Env))
	assert.Equal(t, []string{"empty-run /empty-run ro", "continuo-bin /continuo-bin ro"}, mountsOf(read), "the SQL dbt ran, whose columns the dbt contract must hold")
	assert.Equal(t, []recipe.Role{warehouseRole}, read.Roles)

	snapshot := emptyRunOf(t, goldenSnapshotRun(t))
	assert.Equal(t, []string{recipe.MaskSetupContainer, "empty-sql", "copy-production", "dbt-empty-run", "dbt-job"},
		containerNames(snapshot.Containers))
	copied := containerNamed(t, snapshot, "copy-production")
	assert.Equal(t, testValidationImage(), copied.Image)
	assert.Equal(t, []recipe.Role{warehouseRole}, copied.Roles)
	assert.Equal(t, map[string]string{
		"VALIDATION_OP": "copy_if_exists", "NODE_ID": "sales.history.orders_hist", "TABLE_NAME": "orders_hist",
		"DBT_TARGET_SCHEMA": "_candidate_e2e_rel_669e6eb5", "PROD_SCHEMA": "history",
	}, envMap(copied.Env))
	run := containerNamed(t, snapshot, "dbt-empty-run")
	assert.Equal(t, []string{"dbt", "snapshot", "--select", "orders_hist"}, run.Command[slices.Index(run.Command[2:], "--")+3:])
	assert.Equal(t, map[string]string{
		"VALIDATION_OP": "read_columns", "NODE_ID": "sales.history.orders_hist", "TABLE_NAME": "orders_hist",
		"DBT_TARGET_SCHEMA": "_candidate_e2e_rel_669e6eb5",
	}, envMap(snapshot.Main().Env), "a snapshot's table is a copy of production's, and has no dbt contract")
	assert.Equal(t, []string{"continuo-bin /continuo-bin ro"}, mountsOf(snapshot.Main()))
}

// testValidationImage is the validation image of the test's install.
func testValidationImage() string { return os.Getenv("VALIDATION_IMAGE") }

// The project's own dbt runs only for a dbt model or snapshot whose code the
// release check builds, on a worker that runs the empty SQL step. A worker of
// the protocol before gets the Job it knows, a request that carries no dbt
// names of the node (one sent before execution-controller read them) the same
// one, and every other node its own. None of them runs the team's image, asks
// for the node's memory or lays a fix's overlay over a project it does not
// hold.
func TestEveryOtherValidationKeepsTheJobTheRuntimeRunsAlone(t *testing.T) {
	spec := func(change func(*deploy.ValidationJobSpec)) deploy.ValidationJobSpec {
		s := goldenEmptyRun(t)
		s.Asked = pkgmodel.JobAmounts{MemoryBytes: 2 << 30, CPUMillicores: 500}
		s.SourceOverlayURI, s.Fix, s.ChangedByFix = goldenFixOverlay, true, true
		change(&s)
		return s
	}
	cases := map[string]struct {
		spec deploy.ValidationJobSpec
		op   string
	}{
		"a worker of protocol 20":                 {spec(func(s *deploy.ValidationJobSpec) { s.WorkerProtocol = 20 }), "build_from_sql"},
		"a worker whose protocol is not recorded": {spec(func(s *deploy.ValidationJobSpec) { s.WorkerProtocol = 0 }), "build_from_sql"},
		"a request with no unique id":             {spec(func(s *deploy.ValidationJobSpec) { s.ManifestUniqueID = "" }), "build_from_sql"},
		"a request with no file":                  {spec(func(s *deploy.ValidationJobSpec) { s.OriginalFilePath = "" }), "build_from_sql"},
		"a request with no dbt name":              {spec(func(s *deploy.ValidationJobSpec) { s.DbtName = "" }), "build_from_sql"},
		"a dbt test": {spec(func(s *deploy.ValidationJobSpec) { s.NodeType, s.ValidationOp = "dbt-test", "check_binds" }),
			"check_binds"},
		"an unchanged upstream": {spec(func(s *deploy.ValidationJobSpec) {
			s.ValidationOp, s.ProdSchema, s.CandidateArtifactURI, s.Fix, s.ChangedByFix = "build_from_prod", "analytics", "", false, false
		}), "build_from_prod"},
		"a Python node": {spec(func(s *deploy.ValidationJobSpec) {
			s.NodeType, s.ValidationOp = "python-node", "build_from_columns"
			s.CandidateArtifactURI = "s3://continuo-artifacts/candidate-sql/rel-669e6eb5/fct_orders.json"
		}), "build_from_columns"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			r := emptyRunOf(t, c.spec)
			assert.Equal(t, []string{recipe.MaskSetupContainer, "dbt-job"}, containerNames(r.Containers))
			assert.Equal(t, testValidationImage(), r.Main().Image)
			assert.Equal(t, c.op, envOf(r.Main(), "VALIDATION_OP"))
			assert.Equal(t, pkgmodel.SizeGroupValidation, r.Job.SizeGroup)
			assert.Zero(t, r.Job.Asked)
			assert.False(t, r.Job.Fix)
			for _, in := range r.Inputs {
				assert.Equal(t, model.CandidateInput, in.ID)
			}
		})
	}
}

// A request with no op builds a node from its SQL, so its dbt model is built by
// the project's own dbt too.
func TestAValidationWithNoOpBuildsTheNodeFromItsSQL(t *testing.T) {
	s := goldenEmptyRun(t)
	s.ValidationOp = ""
	assert.Equal(t, emptyRunOf(t, goldenEmptyRun(t)), emptyRunOf(t, s))
}

// The containers of an empty run sign in with one login, so the table dbt
// builds, the copy of production it starts from and the read of its columns
// belong to one owner: the project the node belongs to, or, when dbt loads a
// fix's code, the releasing project's verify login, which creates only in
// candidate schemas.
func TestTheContainersOfAnEmptyRunShareOneLogin(t *testing.T) {
	logins := func(r recipe.Recipe) [][]recipe.Role {
		var out [][]recipe.Role
		for _, c := range r.Containers {
			if len(c.Roles) > 0 {
				out = append(out, c.Roles)
			}
		}
		return out
	}
	other := goldenSnapshotRun(t)
	other.ProjectName, other.Fix = "finance", true
	r := emptyRunOf(t, other)
	assert.Equal(t, "finance", r.Job.Project, "a node of another project than the fixed one signs in as its own project")
	own := []recipe.Role{warehouseRole}
	assert.Equal(t, [][]recipe.Role{own, own, own}, logins(r))

	for _, changedByFix := range []bool{true, false} {
		fixed := goldenSnapshotRun(t)
		fixed.Fix, fixed.ChangedByFix, fixed.SourceOverlayURI = true, changedByFix, goldenFixOverlay
		r = emptyRunOf(t, fixed)
		assert.Equal(t, "sales", r.Job.Project)
		verify := []recipe.Role{{Name: pkgmodel.SecretRoleWarehouseVerify}}
		assert.Equal(t, [][]recipe.Role{verify, verify, verify}, logins(r))
	}
}

// A node of the project a fix changes is built from the project with the fix's
// overlay laid over it, whether the fix changed the node or not. A node of
// another project is
// built from its image alone, and reads no parse cache the fix's compile wrote.
func TestAFixsEmptyRunLaysTheOverlayForEveryNodeOfTheFixedProject(t *testing.T) {
	for _, changedByFix := range []bool{true, false} {
		fixed := goldenEmptyRun(t)
		fixed.Fix, fixed.ChangedByFix, fixed.SourceOverlayURI = true, changedByFix, goldenFixOverlay
		r := emptyRunOf(t, fixed)
		assert.Equal(t, []string{recipe.MaskSetupContainer, "overlay", "empty-sql", "dbt-empty-run", "dbt-job"}, containerNames(r.Containers))
		dbt := containerNamed(t, r, "dbt-empty-run")
		assert.Contains(t, dbt.Command, "--overlay="+overlayDir)
		assert.Contains(t, dbt.Command, "--delete-list="+overlayDeleteList)
		assert.True(t, r.Job.Fix)
	}

	other := goldenEmptyRun(t)
	other.ProjectName, other.Fix = "finance", true
	r := emptyRunOf(t, other)
	assert.Equal(t, []string{recipe.MaskSetupContainer, "empty-sql", "dbt-empty-run", "dbt-job"}, containerNames(r.Containers))
	assert.False(t, r.Job.Fix)
	for _, in := range r.Inputs {
		assert.NotEqual(t, model.ParseCacheInput, in.ID)
	}
}

// An empty run continuo cannot build is refused for good: no compiled SQL, a
// team image with no tag, an install with no validation image, and a run
// command whose --project-dir the copy of the project does not hold.
func TestAnEmptyRunThatCannotBeBuiltIsRefusedForGood(t *testing.T) {
	refused := func(t *testing.T, b *Builder, change func(*deploy.ValidationJobSpec)) error {
		s := goldenEmptyRun(t)
		change(&s)
		_, err := b.LegRecipe(model.ModeValidation, s)
		require.ErrorIs(t, err, pkgevents.ErrPermanent)
		return err
	}
	t.Run("no compiled SQL", func(t *testing.T) {
		assert.ErrorContains(t, refused(t, goldenBuilder(), func(s *deploy.ValidationJobSpec) { s.CandidateArtifactURI = "" }), "submit the release again")
	})
	t.Run("no image tag", func(t *testing.T) {
		assert.ErrorContains(t, refused(t, goldenBuilder(), func(s *deploy.ValidationJobSpec) { s.ImageTag = "" }), "image_tag missing")
	})
	t.Run("no validation image", func(t *testing.T) {
		s := goldenEmptyRun(t)
		t.Setenv("VALIDATION_IMAGE", "")
		_, err := goldenBuilder().LegRecipe(model.ModeValidation, s)
		require.ErrorIs(t, err, pkgevents.ErrPermanent)
	})
	for dir, problem := range map[string]string{"/srv/project": "an absolute path", "../project": "outside the image's working directory"} {
		t.Run("--project-dir "+dir, func(t *testing.T) {
			b := builderWithRunCommand(t, dir)
			assert.ErrorContains(t, refused(t, b, func(*deploy.ValidationJobSpec) {}), problem)
		})
	}
}

// continuo-dbt adds its macros to the project the run command loads, and dbt's
// target folder is the one of its copy, which holds the staged parse cache.
func TestAnEmptyRunFollowsTheCommandsProjectDir(t *testing.T) {
	b := builderWithRunCommand(t, "transform")
	plan, err := b.LegRecipe(model.ModeValidation, goldenEmptyRun(t))
	require.NoError(t, err)
	dbt := containerNamed(t, plan.Recipe, "dbt-empty-run")
	assert.Contains(t, dbt.Command, "--project-dir=transform")
	assert.Equal(t, overlayWorkDir+envOfTargetFolder(t, dbt), envOf(dbt, "DBT_TARGET_PATH"))
}

// envOfTargetFolder is where c mounts the folder the parse cache is staged in.
func envOfTargetFolder(t *testing.T, c recipe.Container) string {
	t.Helper()
	for _, m := range c.Mounts {
		if m.Scratch == parseCacheScratch {
			return m.Path
		}
	}
	t.Fatalf("container %s mounts no parse cache folder", c.Name)
	return ""
}

// builderWithRunCommand is goldenBuilder whose dbt commands name projectDir as
// their --project-dir.
func builderWithRunCommand(t *testing.T, projectDir string) *Builder {
	t.Helper()
	file := filepath.Join(t.TempDir(), "dbt-commands.yaml")
	require.NoError(t, os.WriteFile(file, []byte(strings.ReplaceAll(`default:
  run:        ["dbt", "run", "--project-dir", "DIR", "--select", "{{ node }}"]
  seed:       ["dbt", "seed", "--project-dir", "DIR", "--select", "{{ node }}"]
  snapshot:   ["dbt", "snapshot", "--project-dir", "DIR", "--select", "{{ node }}"]
  test:       ["dbt", "test", "--project-dir", "DIR", "--select", "{{ node }}"]
  build:      ["dbt", "build", "--project-dir", "DIR", "--select", "{{ node }}"]
  seed_build: ["dbt", "seed", "--project-dir", "DIR", "--select", "{{ node }}"]
  parse:      ["dbt", "parse", "--project-dir", "DIR"]
  compile:
    command:       ["dbt", "compile", "--project-dir", "DIR"]
    manifest_path: "/project/target/manifest.json"
`, "DIR", projectDir)), 0o600))
	commands, err := commandcfg.Load(file, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return New(commands, Timeouts{Machine: time.Hour, Start: 15 * time.Minute, Leg: 30 * time.Minute}, "postgres")
}
