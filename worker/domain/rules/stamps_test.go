package rules_test

import (
	"path/filepath"
	"strings"
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// compileJob is a compile Job: the worker's copy of continuo-dbt, a compile
// container that writes the manifest into compile-target with the warehouse
// role, and a compile-extras container with no role that reads the manifest
// and writes its extras into shared. The recipe stamps the manifest and names
// no stamp for the extras.
func compileJob() recipe.Recipe {
	return recipe.Recipe{
		Version: recipe.Version,
		Job:     recipe.Job{Name: "compile-sales-rel-1", Kind: recipe.KindCompile, Project: project, StartTimeoutSeconds: 900, DeadlineSeconds: 3600},
		Scratch: []string{"compile-target", "shared", "continuo-bin"},
		Containers: []recipe.Container{
			{Name: "continuo-dbt-setup", Init: true, Image: continuoDbt, Command: []string{"/continuo-dbt", "install", "/continuo-bin/continuo-dbt"},
				Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileNonroot},
			{Name: "compile", Init: true, Image: teamImage, Command: []string{"/continuo-bin/continuo-dbt", "--", "dbt", "compile"},
				Roles: []recipe.Role{warehouseRole},
				Mounts: []recipe.Mount{{Scratch: "compile-target", Path: "/compile-target"},
					{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}},
				Profile: recipe.ProfileBase},
			{Name: "compile-extras", Image: teamImage, Command: []string{"python3", "/shared/compile_extras.py"},
				Mounts:  []recipe.Mount{{Scratch: "shared", Path: "/shared"}, {Scratch: "compile-target", Path: "/compile-target", ReadOnly: true}},
				Profile: recipe.ProfileBase},
		},
		Outputs: []recipe.File{
			{ID: "manifest", Scratch: "compile-target", Name: "manifest.json", StampName: recipe.StampName{Release: "rel-1", Path: "sales/manifest.json"}},
			{ID: "compile-extras", Scratch: "shared", Name: "compile-extras.json"},
		},
	}
}

// stampedExtras is r asking the worker to stamp the compile extras, which
// the compile-extras container writes with no role.
func stampedExtras(r recipe.Recipe) recipe.Recipe {
	r.Outputs[1].StampName = recipe.StampName{Release: "rel-1", Path: "sales/compile-extras.json"}
	return r
}

// A recipe that asks the worker to stamp an output whose folder a container
// with no secret role writes is refused with stamp_refused, naming that
// container, the folder and the output: the stamp would vouch for a file whose
// writer runs a command no policy checks.
func TestAStampOnAnOutputAContainerWithoutARoleWritesIsRefused(t *testing.T) {
	refusal, refused := workerRules.Check(stampedExtras(compileJob()))
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalStampRefused, refusal.Rule)
	assert.Equal(t, "container compile-extras writes the folder shared, which holds the output compile-extras the recipe asks to stamp, "+
		"and it carries no secret role", refusal.Text)
	assert.Equal(t, "refused (stamp_refused): "+refusal.Text, refusal.Sentence(), "as the exit record says it")
}

// The rule holds in a Job that runs a fix's code too: the worker's rules on
// the files a container with a role reads do not apply there, and its rule on
// what it stamps does.
func TestAStampOnAnOutputAContainerWithoutARoleWritesIsRefusedInAFixsJob(t *testing.T) {
	r := stampedExtras(compileJob())
	r.Job.Fix = true
	refusal, refused := workerRules.Check(r)
	require.True(t, refused)
	assert.Equal(t, pkgmodel.WorkerRefusalStampRefused, refusal.Rule)
}

// A stamped output passes when only containers with a role, or the worker's
// own copy of continuo-dbt, write its folder, or when a container with no role
// only reads it; an output that names no stamp passes whoever writes it.
func TestTheWritersOfAStampedOutputsFolder(t *testing.T) {
	for name, c := range map[string]struct {
		recipe  func() recipe.Recipe
		refused bool
	}{
		"only a container with a role writes it": {func() recipe.Recipe {
			r := compileJob()
			r.Outputs = r.Outputs[:1]
			return r
		}, false},
		"only the worker's copy of continuo-dbt writes it": {func() recipe.Recipe {
			r := compileJob()
			r.Outputs = append(r.Outputs, recipe.File{ID: "program", Scratch: "continuo-bin", Name: "continuo-dbt",
				StampName: recipe.StampName{Path: "continuo-dbt"}})
			return r
		}, false},
		"an output that names no stamp, whoever writes it": {compileJob, false},
		"a container with no role that only reads it": {func() recipe.Recipe {
			r := stampedExtras(compileJob())
			r.Containers[2].Mounts[0].ReadOnly = true
			return r
		}, false},
		"a container with no role that writes it": {func() recipe.Recipe { return stampedExtras(compileJob()) }, true},
		"continuo-dbt's image with another command": {func() recipe.Recipe {
			r := compileJob()
			r.Containers[0].Command = []string{"/continuo-dbt", "--workdir=/work", "--", "/continuo-dbt"}
			r.Outputs = append(r.Outputs, recipe.File{ID: "program", Scratch: "continuo-bin", Name: "continuo-dbt",
				StampName: recipe.StampName{Path: "continuo-dbt"}})
			return r
		}, true},
	} {
		_, refused := workerRules.Stamps(c.recipe())
		assert.Equal(t, c.refused, refused, name)
	}
}

// Every recipe execution-controller writes keeps the rule: each golden
// recipe stamps only what the worker's own steps or containers with a role
// wrote.
func TestEveryGoldenRecipeKeepsTheStampRule(t *testing.T) {
	paths, err := filepath.Glob(goldenDir + "*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, p := range paths {
		name := strings.TrimSuffix(filepath.Base(p), ".recipe.json")
		refusal, refused := workerRules.Stamps(golden(t, name))
		assert.False(t, refused, "%s: %s", name, refusal.Text)
	}
}
