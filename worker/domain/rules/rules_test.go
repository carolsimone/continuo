package rules_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/worker/domain/rules"
	"github.com/carolsimone/continuo/worker/domain/secretroles"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	goldenDir    = "../../../pkg/recipe/testdata/"
	continuoDbt  = "ghcr.io/carolsimone/continuo-dbt@sha256:2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41c0ffee2c41"
	runtime      = "ghcr.io/carolsimone/continuo-python-runtime-postgres@sha256:9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07c0ffee9d07"
	teamImage    = "acme/sales@sha256:4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1c0ffee4be1"
	sidecarImage = "ghcr.io/carolsimone/continuo-s3-sidecar@sha256:5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1c0ffee5ca1"
	project      = "sales"
)

// The roles the containers of the tests name.
var (
	warehouseRole = recipe.Role{Name: pkgmodel.SecretRoleWarehouse}
	csvSourceRole = recipe.Role{Name: pkgmodel.SecretRoleCSVSource}
)

// maskSetup is the mask-setup step of a recipe: continuo's continuo-dbt
// image copying mask and continuo-dbt into the continuo-bin folder.
func maskSetup() recipe.Container {
	return recipe.Container{Name: recipe.MaskSetupContainer, Init: true, Image: continuoDbt, Command: []string{"/mask", "install", "/continuo-bin"},
		Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileNonroot}
}

// goldenNames are the names of every golden recipe of pkg/recipe/testdata.
func goldenNames(t *testing.T) []string {
	t.Helper()
	paths, err := filepath.Glob(goldenDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	names := make([]string, 0, len(paths))
	for _, p := range paths {
		names = append(names, strings.TrimSuffix(filepath.Base(p), ".recipe.json"))
	}
	return names
}

// golden reads the golden recipe of the name from pkg/recipe/testdata.
func golden(t *testing.T, name string) recipe.Recipe {
	t.Helper()
	raw, err := os.ReadFile(goldenDir + name + ".recipe.json") //nolint:gosec // G304: one of the golden files execution-controller's tests write.
	require.NoError(t, err)
	r, err := recipe.Decode(raw)
	require.NoError(t, err)
	return r
}

// workerRules are the worker's rules as the chart sets them for the golden
// recipes' images: the continuo-dbt image's copy step is the worker's own,
// and the runtime image reads a file continuo's side wrote only as data. The
// tag the chart names beside the digest does not change which image it is.
// The images come from continuo's own repositories, the team image prefix
// acme and the registry of the Python project's images, which an operator
// lists, and a Job may run for the longest deadline continuo writes. Each
// project of the golden recipes maps every role they name.
var workerRules = rules.Rules{
	ContinuoDbt:        strings.Replace(continuoDbt, "@", ":v0.30.0@", 1),
	ContinuoImages:     []string{strings.Replace(runtime, "@", ":v0.18.0@", 1)},
	AllowedImages:      []string{"ghcr.io/carolsimone", "acme", "registry.acme.com"},
	MaxDeadlineSeconds: 698400,
	SecretRoles:        everyRole("sales", "crm"),
}

// everyRole maps every role of each project: its logins, its CSV source and
// the API Secret continuo-api-crm.
func everyRole(projects ...string) secretroles.Map {
	out := secretroles.Map{}
	for _, p := range projects {
		out[p] = secretroles.Project{
			Roles: map[pkgmodel.SecretRole]secretroles.Mapping{
				pkgmodel.SecretRoleWarehouse:       {Secret: "warehouse-" + p},
				pkgmodel.SecretRoleWarehouseVerify: {Secret: "warehouse-verify-" + p},
				pkgmodel.SecretRoleCSVSource:       {Secret: "job-s3", Keys: []secretroles.Key{{Env: "AWS_ACCESS_KEY_ID", Key: "access-key-id"}}},
			},
			APISecrets: []string{"continuo-api-crm"},
		}
	}
	return out
}

// dbtTask is a dbt task whose team container reads its parse cache with the
// warehouse role.
func dbtTask() recipe.Recipe {
	return recipe.Recipe{
		Version: recipe.Version,
		Job:     recipe.Job{Name: "prod-sales-fct-orders", Kind: recipe.KindTask, Project: project, StartTimeoutSeconds: 900, DeadlineSeconds: 3600},
		Scratch: []string{"parse-cache", "work", "continuo-bin"},
		Containers: []recipe.Container{
			maskSetup(),
			{Name: "dbt-job", Image: teamImage, Command: []string{"/continuo-bin/mask", "--", "/continuo-bin/continuo-dbt", "--", "dbt", "run"}, Roles: []recipe.Role{warehouseRole},
				Mounts: []recipe.Mount{{Scratch: "parse-cache", Path: "/app/target"}, {Scratch: "work", Path: "/work"},
					{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}},
				Profile: recipe.ProfileBase},
		},
		Inputs: []recipe.File{{ID: "parse-cache", Scratch: "parse-cache", Name: "partial_parse.msgpack", Optional: true,
			StampName: recipe.StampName{Path: "parse-cache/sales/sha256-4be1/partial_parse.msgpack"}}},
	}
}

// withPrep is r with a container that carries no role and writes the folder
// work, which the dbt container reads with the warehouse role.
func withPrep(r recipe.Recipe) recipe.Recipe {
	prep := recipe.Container{Name: "prep", Init: true, Image: sidecarImage, Command: []string{"python", "/prep.py"},
		Mounts: []recipe.Mount{{Scratch: "work", Path: "/work"}}, Profile: recipe.ProfileNonroot}
	r.Containers = append([]recipe.Container{prep}, r.Containers...)
	return r
}

// The worker's longest deadline holds for the whole time a Job may exist, its
// wait for a machine included: that is the deadline the Job gets. A recipe
// whose machine timeout and deadline together pass it is refused with
// deadline_over_cap, though its deadline alone does not.
func TestTheLongestDeadlineCountsTheWaitForAMachine(t *testing.T) {
	r := dbtTask()
	r.Job.MachineTimeoutSeconds, r.Job.DeadlineSeconds = 86400, 612000
	refusal, _ := workerRules.Check(r, pkgmodel.MaxJobSizes{})
	assert.NotEqual(t, pkgmodel.WorkerRefusalDeadlineOverCap, refusal.Rule, "exactly the longest")

	r.Job.MachineTimeoutSeconds++
	refusal, refused := workerRules.Check(r, pkgmodel.MaxJobSizes{})
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalDeadlineOverCap, refusal.Rule)
	assert.Equal(t, "the Job's deadline of 698401 seconds is over the worker's maximum (WORKER_MAX_DEADLINE_SECONDS)", refusal.Text)
}

// A container without a role that writes the folder the dbt container reads
// with the warehouse role could plant code that container runs with the
// warehouse login: the recipe is refused with folder_refused, naming the
// writer, the folder, the reader and the role.
func TestAContainerWithoutTheSecretThatWritesTheFolderASecretContainerReadsIsRefused(t *testing.T) {
	refusal, refused := workerRules.Folders(withPrep(dbtTask()))
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalFolderRefused, refusal.Rule)
	assert.Equal(t, "container prep writes the folder work, which container dbt-job reads with the role warehouse", refusal.Text)
	assert.Equal(t, "refused (folder_refused): "+refusal.Text, refusal.Sentence(), "as the exit record says it")
}

// The same recipe in a Job that runs a fix's code, code no person has
// reviewed by design, is accepted: the rule does not apply to it.
func TestTheSameRecipeInAJobThatRunsAFixsCodeIsAccepted(t *testing.T) {
	r := withPrep(dbtTask())
	r.Job.Fix = true
	_, refused := workerRules.Folders(r)
	assert.False(t, refused)
}

func TestTheWritersAFolderOfASecretContainerMayHave(t *testing.T) {
	for name, c := range map[string]struct {
		recipe  func() recipe.Recipe
		refused bool
	}{
		"the worker's copy of continuo-dbt": {dbtTask, false},
		"a writer with the same role": {func() recipe.Recipe {
			r := withPrep(dbtTask())
			r.Containers[0].Roles = []recipe.Role{warehouseRole}
			return r
		}, false},
		"a writer with the role among others": {func() recipe.Recipe {
			r := withPrep(dbtTask())
			r.Containers[0].Roles = []recipe.Role{csvSourceRole, warehouseRole}
			// The dbt container only reads work, so it writes nothing that prep
			// reads with the role dbt-job does not carry.
			r.Containers[2].Mounts[1].ReadOnly = true
			return r
		}, false},
		"a reader that holds a role its writer lacks": {func() recipe.Recipe {
			r := withPrep(dbtTask())
			r.Containers[0].Roles = []recipe.Role{csvSourceRole, warehouseRole}
			return r
		}, true},
		"a writer with another role only": {func() recipe.Recipe {
			r := withPrep(dbtTask())
			r.Containers[0].Roles = []recipe.Role{csvSourceRole}
			return r
		}, true},
		"a container that only reads the folder": {func() recipe.Recipe {
			r := withPrep(dbtTask())
			r.Containers[0].Mounts[0].ReadOnly = true
			return r
		}, false},
		"continuo-dbt's image with another command": {func() recipe.Recipe {
			r := dbtTask()
			r.Containers[0].Command = []string{"/continuo-dbt", "--workdir=/continuo-bin", "--overlay=/work", "--", "/continuo-dbt"}
			return r
		}, true},
		"another image with continuo-dbt's install command": {func() recipe.Recipe {
			r := dbtTask()
			r.Containers[0].Image = sidecarImage
			return r
		}, true},
		"continuo-dbt's repository at another digest": {func() recipe.Recipe {
			r := dbtTask()
			r.Containers[0].Image = "ghcr.io/carolsimone/continuo-dbt@sha256:" + strings.Repeat("e", 64)
			return r
		}, true},
	} {
		_, refused := workerRules.Folders(c.recipe())
		assert.Equal(t, c.refused, refused, name)
	}
}

// The empty SQL step is the one container without a role that may write a
// folder a container with the login reads: continuo's own image, running that
// step and nothing else, on a file nothing in the pod can have changed.
func TestOnlyTheEmptySQLStepMayWriteAFolderOfASecretContainerWithoutARole(t *testing.T) {
	_, refused := workerRules.Folders(golden(t, "empty-run-model"))
	require.False(t, refused)

	for name, change := range map[string]func(r *recipe.Recipe, step *recipe.Container){
		"another image": func(_ *recipe.Recipe, step *recipe.Container) { step.Image = teamImage },
		"another command": func(_ *recipe.Recipe, step *recipe.Container) {
			step.Command = append(step.Command, "--help")
		},
		"another op": func(_ *recipe.Recipe, step *recipe.Container) { step.Env[0].Value = "build_from_sql" },
		"no op":      func(_ *recipe.Recipe, step *recipe.Container) { step.Env = step.Env[1:] },
		"an op named twice": func(_ *recipe.Recipe, step *recipe.Container) {
			step.Env = append(step.Env, recipe.EnvVar{Name: recipe.ValidationOpEnv, Value: "drop_schema"})
		},
		"a setting the step does not know": func(_ *recipe.Recipe, step *recipe.Container) {
			step.Env = append(step.Env, recipe.EnvVar{Name: "PYTHONPATH", Value: "/candidate"})
		},
		"a folder it reads that another container writes": func(r *recipe.Recipe, _ *recipe.Container) {
			prep := recipe.Container{Name: "prep", Init: true, Image: sidecarImage,
				Mounts: []recipe.Mount{{Scratch: "candidate", Path: "/candidate"}}, Profile: recipe.ProfileNonroot}
			r.Containers = append([]recipe.Container{prep}, r.Containers...)
		},
		"a folder it reads that a container with a role writes": func(r *recipe.Recipe, _ *recipe.Container) {
			r.Containers[2].Mounts = append(r.Containers[2].Mounts, recipe.Mount{Scratch: "candidate", Path: "/c"})
		},
	} {
		r := golden(t, "empty-run-model")
		require.Equal(t, recipe.EmptySQLContainer, r.Containers[1].Name)
		change(&r, &r.Containers[1])
		refusal, refused := workerRules.Folders(r)
		if assert.True(t, refused, name) {
			assert.Equal(t, pkgmodel.WorkerRefusalFolderRefused, refusal.Rule, name)
		}
	}
}

// The SQL the team's dbt runs with the login is the compiled SQL's, so that
// file must match its stamp, although no container with a role reads it.
func TestTheFileTheEmptySQLStepReadsMustMatchItsStamp(t *testing.T) {
	r := golden(t, "empty-run-snapshot")
	assert.ElementsMatch(t, []string{"candidate", "parse-cache"}, keys(workerRules.Stamped(r)))

	for i := range r.Inputs {
		r.Inputs[i].StampName = recipe.StampName{}
	}
	assert.ElementsMatch(t, []string{"candidate", "parse-cache"}, keys(workerRules.Stamped(r)), "an input with no stamp name is refused, not trusted")
}

// Every recipe execution-controller writes keeps the rule: each golden
// recipe is accepted.
func TestEveryGoldenRecipeKeepsTheSharedFolderRule(t *testing.T) {
	paths, err := filepath.Glob(goldenDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, p := range paths {
		name := strings.TrimSuffix(filepath.Base(p), ".recipe.json")
		refusal, refused := workerRules.Folders(golden(t, name))
		assert.False(t, refused, "%s: %s", name, refusal.Text)
	}
}

// A file reaches a container with a Secret only once its stamp matched,
// unless the Job runs a fix's code, or every such container runs one of
// continuo's own images and the recipe names no stamp for the file, which
// continuo's side wrote and the image reads only as data.
func TestWhichInputsMustMatchTheirStamp(t *testing.T) {
	for name, want := range map[string][]string{
		"dbt-run":                    {"parse-cache"},
		"dbt-full-refresh":           {"parse-cache"},
		"seed-full-refresh-override": {"parse-cache"},
		"seed-build":                 {"parse-cache"},
		"validation-dbt":             {"candidate"},
		"empty-run-model":            {"candidate", "parse-cache"},
		"empty-run-snapshot":         {"candidate", "parse-cache"},
		"empty-run-fix":              nil,
		"validation-python-csv":      nil,
		"validation-seed-check":      nil,
		"validation-from-prod":       nil,
		"seed-build-fix":             nil,
		"compile-fix":                nil,
		"compile":                    nil,
		"python-csv":                 nil,
	} {
		assert.ElementsMatch(t, want, keys(workerRules.Stamped(golden(t, name))), name)
	}
}

func TestAFileAContainerOfTheTeamReadsMustMatchItsStampEvenBesideContinuosImage(t *testing.T) {
	r := golden(t, "validation-python-csv")
	require.Empty(t, workerRules.Stamped(r), "continuo's runtime reads the spec only as data")

	team := recipe.Container{Name: "peek", Init: true, Image: teamImage, Roles: []recipe.Role{warehouseRole},
		Mounts: []recipe.Mount{{Scratch: "candidate", Path: "/candidate", ReadOnly: true}}, Profile: recipe.ProfileBase}
	r.Containers = append([]recipe.Container{team}, r.Containers...)
	assert.Equal(t, []string{"candidate"}, keys(workerRules.Stamped(r)))

	r = golden(t, "validation-python-csv")
	r.Containers[len(r.Containers)-1].Image = teamImage
	assert.Equal(t, []string{"candidate"}, keys(workerRules.Stamped(r)), "the runtime's command in a team's image is the team's code")

	r = golden(t, "validation-dbt")
	assert.Equal(t, []string{"candidate"}, keys(workerRules.Stamped(r)),
		"a file the recipe names a stamp for is checked whichever image reads it")
	r.Inputs[0].StampName = recipe.StampName{}
	assert.Empty(t, workerRules.Stamped(r), "one it names no stamp for is data continuo's image reads")
}

func keys(m map[string]bool) []string {
	var out []string
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	return out
}
