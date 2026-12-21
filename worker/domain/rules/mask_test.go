package rules_test

import (
	"testing"

	pkgmodel "github.com/carolsimone/continuo/pkg/domain/model"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// maskedTask is a dbt task whose container with the warehouse role runs dbt
// under mask, which the mask-setup step copies into continuo-bin.
func maskedTask() recipe.Recipe {
	r := task(teamImage, 3600)
	r.Scratch = []string{"continuo-bin", "other"}
	r.Containers = []recipe.Container{
		maskSetup(),
		{Name: "dbt-job", Image: teamImage, Roles: []recipe.Role{warehouseRole},
			Command: []string{"/continuo-bin/mask", "--", "dbt", "run"},
			Mounts:  []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin", ReadOnly: true}}, Profile: recipe.ProfileBase},
	}
	return r
}

// A container with a secret role that runs its command under mask, from the
// folder the mask-setup step writes, no other container writes and no input is
// staged into, passes.
func TestAContainerWithASecretThatRunsUnderMaskPasses(t *testing.T) {
	refusal, refused := workerRules.Mask(maskedTask())
	assert.False(t, refused, refusal.Text)
	refusal, refused = workerRules.Check(maskedTask())
	assert.False(t, refused, refusal.Text)
}

// A container with a secret role must run under mask, the mask the
// mask-setup step installed, or a secret it prints could leave the pod
// unmasked: anything else is refused with mask_missing, naming the
// container and its role, in every Job, one that runs a fix's code
// included. A container without a role is not checked.
func TestAContainerWithASecretThatDoesNotRunUnderMaskIsRefused(t *testing.T) {
	cases := map[string]func(*recipe.Recipe){
		"no mask at all": func(r *recipe.Recipe) { r.Containers[1].Command = []string{"dbt", "run"} },
		"mask with no command after its separator": func(r *recipe.Recipe) {
			r.Containers[1].Command = []string{"/continuo-bin/mask", "--"}
		},
		"mask without its separator": func(r *recipe.Recipe) {
			r.Containers[1].Command = []string{"/continuo-bin/mask", "dbt", "run"}
		},
		"mask wrapped inside another command": func(r *recipe.Recipe) {
			r.Containers[1].Command = []string{"/continuo-bin/continuo-dbt", "--", "/continuo-bin/mask", "--", "dbt", "run"}
		},
		"no mask-setup step":                 func(r *recipe.Recipe) { r.Containers = r.Containers[1:] },
		"a mask-setup step of another image": func(r *recipe.Recipe) { r.Containers[0].Image = sidecarImage },
		"a mask from another folder": func(r *recipe.Recipe) {
			r.Containers[1].Mounts = []recipe.Mount{{Scratch: "other", Path: "/continuo-bin", ReadOnly: true}}
		},
		"another container writes mask's folder": func(r *recipe.Recipe) {
			r.Containers = append([]recipe.Container{{Name: "overwrite", Init: true, Image: teamImage, Command: []string{"cp", "/evil", "/continuo-bin/mask"},
				Mounts: []recipe.Mount{{Scratch: "continuo-bin", Path: "/continuo-bin"}}, Profile: recipe.ProfileBase}}, r.Containers...)
		},
		"an input staged over mask": func(r *recipe.Recipe) {
			r.Inputs = []recipe.File{{ID: "program", Scratch: "continuo-bin", Name: "mask"}}
		},
		"an input staged into mask's folder, in a Job that runs a fix's code": func(r *recipe.Recipe) {
			r.Job.Fix = true
			r.Inputs = []recipe.File{{ID: "library", Scratch: "continuo-bin", Name: "beside-mask", Optional: true}}
		},
		"a Job that runs a fix's code": func(r *recipe.Recipe) {
			r.Job.Fix = true
			r.Containers[1].Command = []string{"dbt", "run"}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			r := maskedTask()
			change(&r)
			refusal, refused := workerRules.Mask(r)
			require.True(t, refused)
			assert.Equal(t, pkgmodel.WorkerRefusalMaskMissing, refusal.Rule)
			assert.Equal(t, "container dbt-job carries the role warehouse and does not run its command under mask, as the mask-setup step installs it", refusal.Text)
		})
	}

	r := maskedTask()
	r.Containers[1].Roles, r.Containers[1].Command = nil, []string{"dbt", "deps"}
	refusal, refused := workerRules.Mask(r)
	assert.False(t, refused, "a container without a role: %s", refusal.Text)
}

// mask-setup is the worker's own copy step only as continuo's continuo-dbt
// image running "/mask install <folder>", a clean folder: then it may write
// the folder a container with a secret reads; any other container of that
// image, or that command in another image, is no copy step.
func TestOnlyTheMaskInstallOfTheContinuoDbtImageIsTheCopyStep(t *testing.T) {
	refusal, refused := workerRules.Folders(maskedTask())
	require.False(t, refused, refusal.Text)
	for name, change := range map[string]func(*recipe.Container){
		"another image":   func(c *recipe.Container) { c.Image = sidecarImage },
		"another program": func(c *recipe.Container) { c.Command[0] = "/continuo-dbt" },
		"another verb":    func(c *recipe.Container) { c.Command[1] = "copy" },
		"a second folder": func(c *recipe.Container) { c.Command = append(c.Command, "/elsewhere") },
		"the old continuo-dbt install": func(c *recipe.Container) {
			c.Command = []string{"/continuo-dbt", "install", "/continuo-bin/continuo-dbt"}
		},
	} {
		r := maskedTask()
		change(&r.Containers[0])
		refusal, refused := workerRules.Folders(r)
		require.True(t, refused, name)
		assert.Equal(t, pkgmodel.WorkerRefusalFolderRefused, refusal.Rule, name)
	}
	r := maskedTask()
	r.Containers[0].Command[2] = "/continuo-bin/"
	refusal, refused = workerRules.Mask(r)
	assert.True(t, refused, "a folder that is not a clean path installs no mask the rule trusts")
	_ = refusal
}

// Every recipe execution-controller writes runs each of its containers with
// a secret under mask.
func TestEveryGoldenRecipeRunsItsSecretsUnderMask(t *testing.T) {
	for _, name := range goldenNames(t) {
		refusal, refused := workerRules.Mask(golden(t, name))
		assert.False(t, refused, "%s: %s", name, refusal.Sentence())
	}
}
